package kvfile

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"sync"

	protobuf_go_lite "github.com/aperturerobotics/protobuf-go-lite"
	"github.com/pkg/errors"
)

// indexWriteBufferSize is the buffer size used by WriteIndex to batch index writes.
const indexWriteBufferSize = 64 << 10

// indexWriterPool reuses 64 KiB buffered writers across WriteIndex calls.
var indexWriterPool = sync.Pool{
	New: func() any {
		return bufio.NewWriterSize(nil, indexWriteBufferSize)
	},
}

// Writer allows progressively writing values to a kvfile.
// The index will be written once the writer is closed (flushed).
// Note: keys must not contain duplicates or an error will be returned.
// Concurrency safe: mtx serializes single-writer I/O across WriteValue,
// SetReach, Len, GetPos, and Close. go-kvfile does not depend on util/csync,
// so callers that need cancelable waits while a write blocks must supply a
// context-aware io.Writer or serialize writes externally.
type Writer struct {
	// out is the underlying writer for values and the trailing index.
	out io.Writer
	// mtx serializes single-writer I/O and guards buf, idx, pos, and fin.
	mtx sync.Mutex
	// buf is the reusable copy buffer for WriteValue.
	buf []byte
	// idx holds pending index entries until Close flushes them.
	idx []*IndexEntry
	// pos is the total number of bytes written to out.
	pos uint64
	// fin reports whether Close has run or a write error closed the writer.
	fin bool
}

// NewWriter builds a new writer.
func NewWriter(out io.Writer) *Writer {
	return &Writer{out: out}
}

// WriteValue writes a key/value pair to the kvfile writer.
//
// The writer is closed if an error is returned.
func (w *Writer) WriteValue(key []byte, valueRdr io.Reader) error {
	w.mtx.Lock()
	defer w.mtx.Unlock()

	if w.fin {
		return errors.New("writer is already closed")
	}

	offset := w.pos
	buf := w.getBufLocked()
	nw, err := io.CopyBuffer(w.out, valueRdr, buf)
	// io.CopyBuffer returns int64, check non-negative before uint64 conversion
	if nw < 0 {
		// This indicates an issue with the io.CopyBuffer implementation or the underlying writer
		return errors.Errorf("io.CopyBuffer returned negative bytes written: %d", nw)
	}
	// Check for overflow before addition
	if w.pos > math.MaxUint64-uint64(nw) {
		w.fin = true // Mark as finished due to overflow
		return errors.Errorf("kvfile size overflowed uint64 writing value for key %s", string(key))
	}
	w.pos += uint64(nw)
	if err != nil {
		if err == io.EOF {
			// io.CopyBuffer documentation doesn't explicitly state it returns io.EOF.
			// It returns nil upon successful copy of the entire source.
			// Let's treat nil error as success. Other errors are real errors.
			err = nil
		} else {
			w.fin = true
		}
	}

	// nw is already checked non-negative
	w.idx = append(w.idx, &IndexEntry{
		Key:    key,
		Offset: offset,
		Size:   uint64(nw),
	})

	// Return the original error from io.CopyBuffer if it wasn't io.EOF
	return err
}

// Len returns the number of values written so far. The next value written is
// value Len().
func (w *Writer) Len() int {
	w.mtx.Lock()
	defer w.mtx.Unlock()
	return len(w.idx)
}

// SetReach records reach as the reach of value i, counted in write order, as
// IndexEntry describes. A writer learns a value's reach after writing the
// values it covers, so it sets the reach before Close and not with the value.
// The reach must lie within the values written by Close.
func (w *Writer) SetReach(i int, reach uint64) error {
	w.mtx.Lock()
	defer w.mtx.Unlock()

	if w.fin {
		return errors.New("writer is already closed")
	}
	if i < 0 || i >= len(w.idx) {
		return errors.Errorf("value %d not written", i)
	}
	w.idx[i].Reach = reach
	return nil
}

// GetPos returns the current write position (written size).
func (w *Writer) GetPos() uint64 {
	w.mtx.Lock()
	defer w.mtx.Unlock()
	return w.pos
}

// Close completes the Writer by writing the index to the file.
func (w *Writer) Close() error {
	w.mtx.Lock()
	defer w.mtx.Unlock()

	if w.fin {
		return errors.New("writer is already closed")
	}

	idx := w.idx
	w.fin, w.idx = true, nil
	for _, entry := range idx {
		if entry.Reach > w.pos {
			return errors.Errorf("reach %d of key %q is past the values' end %d", entry.Reach, entry.Key, w.pos)
		}
	}
	nw, err := WriteIndex(w.out, idx, w.pos)
	w.pos += nw
	return err
}

// getBufLocked gets or allocates the scratch buffer for copies
func (w *Writer) getBufLocked() []byte {
	if len(w.buf) == 0 {
		// size from io.Copy
		w.buf = make([]byte, 32*1024)
	}
	return w.buf
}

// WriteIteratorFunc is a function that returns key/value pairs to write.
// The callback should return one key at a time in the order they should be written to the file.
// Return nil, nil or nil, io.EOF if no keys remain.
type KeyIteratorFunc func() (key []byte, err error)

// WriteValueFunc is a function that writes the value for a key to a writer.
// Return the number of bytes written and any error.
type WriteValueFunc func(wr io.Writer, key []byte) (uint64, error)

// Write writes the given key/value pairs to the store in writer.
// Serializes and writes the key/value pairs.
// Note: keys must not contain duplicates or an error will be returned.
// The values will be stored in the order of the original keys slice.
// writeValue should write the given value to the writer returning the number of bytes written.
func Write(writer io.Writer, keys [][]byte, writeValue WriteValueFunc) error {
	var idx int
	return WriteIterator(writer, func() (key []byte, err error) {
		if idx >= len(keys) {
			return nil, nil
		}
		idx++
		return keys[idx-1], nil
	}, writeValue)
}

// WriteIndex sorts and checks the index entries and writes them to a file.
//
// pos is the position the writer is located at in the file.
// returns the number of bytes written (end pos - pos).
func WriteIndex(writer io.Writer, index []*IndexEntry, pos uint64) (uint64, error) {
	// Reuse a pooled 64 KiB buffered writer unless the caller already supplied one.
	startPos := pos
	bw, ok := writer.(*bufio.Writer)
	if !ok || bw.Size() < indexWriteBufferSize {
		bw = indexWriterPool.Get().(*bufio.Writer)
		bw.Reset(writer)
		defer func() {
			bw.Reset(nil)
			indexWriterPool.Put(bw)
		}()
	}

	// sort the index entries
	slices.SortStableFunc(index, func(a, b *IndexEntry) int {
		return bytes.Compare(a.Key, b.Key)
	})

	// write the index entries
	indexEntryPos := make([]uint64, len(index)+1)
	var buf []byte
	var prevKey []byte
	for i, indexEntry := range index {
		if i != 0 && bytes.Equal(indexEntry.Key, prevKey) {
			return pos - startPos, errors.New("duplicate key while writing")
		}
		prevKey = indexEntry.Key

		indexEntrySize := indexEntry.SizeVT()
		if cap(buf) < indexEntrySize {
			buf = make([]byte, indexEntrySize, indexEntrySize*2)
		} else {
			buf = buf[:indexEntrySize]
		}

		_, err := indexEntry.MarshalToSizedBufferVT(buf)
		if err != nil {
			return pos - startPos, err
		}

		// write all of buf to the buffered writer
		var nw int
		for nw < len(buf) {
			n, err := bw.Write(buf[nw:])
			if err != nil {
				return pos - startPos, err
			}
			// Check non-negative before conversion
			if n < 0 {
				return pos - startPos, errors.New("writer returned negative bytes written for index entry")
			}
			// Check for overflow before addition
			if pos > math.MaxUint64-uint64(n) {
				return pos - startPos, errors.New("kvfile size overflowed uint64 writing index entry")
			}
			nw += n
			pos += uint64(n)
		}

		// pos = the position just after the index entry
		// this is the position of the entry size varint
		indexEntryPos[i] = pos

		// write the varint size of the entry
		entrySizeBytes := nw // nw is the size of the marshalled entry
		buf = buf[:0]
		// Check non-negative before conversion (nw is int, should be >= 0 here)
		if entrySizeBytes < 0 {
			return pos - startPos, errors.New("internal error: negative index entry size")
		}
		buf = protobuf_go_lite.AppendVarint(buf, uint64(entrySizeBytes))
		nw = 0
		for nw < len(buf) {
			n, err := bw.Write(buf[nw:])
			if err != nil {
				return pos - startPos, err
			}
			// Check non-negative before conversion
			if n < 0 {
				return pos - startPos, errors.New("writer returned negative bytes written for index entry size")
			}
			// Check for overflow before addition
			// Note: The original code added uint64(nw) here, which seems wrong.
			// It should add uint64(n), the number of bytes just written.
			if pos > math.MaxUint64-uint64(n) {
				return pos - startPos, errors.New("kvfile size overflowed uint64 writing index entry size")
			}
			nw += n
			pos += uint64(n)
		}

		// pos = the position just after the size varint
	}

	// write the index entry positions (fixed size uint64)
	// the last entry position is the number of entries
	indexEntryPos[len(indexEntryPos)-1] = uint64(len(index))
	for _, entryPos := range indexEntryPos {
		buf = binary.LittleEndian.AppendUint64(buf[:0], entryPos)
		var nw int
		for nw < len(buf) {
			n, err := bw.Write(buf[nw:])
			if err != nil {
				return pos - startPos, err
			}
			// Check non-negative before conversion
			if n < 0 {
				return pos - startPos, errors.New("writer returned negative bytes written for index position")
			}
			// Check for overflow before addition
			if pos > math.MaxUint64-uint64(n) {
				return pos - startPos, errors.New("kvfile size overflowed uint64 writing index position")
			}
			nw += n
			pos += uint64(n)
		}
	}

	// Flush the buffered index before reporting completion.
	if err := bw.Flush(); err != nil {
		return pos - startPos, err
	}

	return pos - startPos, nil
}

// WriteIterator writes the key/value pairs using the given iterators.
//
// WriteValueFunc writes a value and returns number of bytes written and any error.
// WriteIteratorFunc is a function that returns key/value pairs to write.
//
// Note: keys must not contain duplicates or an error will be returned.
func WriteIterator(writer io.Writer, keyIterator KeyIteratorFunc, writeValueFunc WriteValueFunc) error {
	// write the values and build the index
	var index []*IndexEntry
	var pos uint64

	for {
		nextKey, err := keyIterator()
		if err != nil {
			if err == io.EOF {
				break
			}
			return err
		}
		if len(nextKey) == 0 {
			break
		}

		offset := pos
		nw, err := writeValueFunc(writer, nextKey)
		if err != nil {
			return err
		}
		pos += nw
		index = append(index, &IndexEntry{
			Key:    nextKey,
			Offset: offset,
			Size:   nw,
		})
	}

	_, err := WriteIndex(writer, index, pos)
	if err != nil {
		return err
	}

	// done
	return nil
}

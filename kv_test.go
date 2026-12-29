package kvfile

import (
	"bytes"
	"io"
	"strconv"
	"sync"
	"testing"

	"github.com/pkg/errors"
)

func TestKvStore(t *testing.T) {
	var buf bytes.Buffer
	keys := [][]byte{
		[]byte("test-1"),
		[]byte("test-2"),
		[]byte("test-3"),
	}
	vals := [][]byte{
		[]byte("val-1"),
		[]byte("val-2"),
		[]byte("val-3"),
	}
	// we write the keys in sequential order, use that here:
	var index int
	err := Write(&buf, keys, func(wr io.Writer, key []byte) (uint64, error) {
		nw, err := wr.Write(vals[index])
		if err != nil {
			return 0, err
		}
		index++
		return uint64(nw), nil //nolint:gosec
	})
	if err != nil {
		t.Fatal(err.Error())
	}

	bufReader := bytes.NewReader(buf.Bytes())
	rdr, err := BuildReader(bufReader, uint64(buf.Len())) //nolint:gosec
	if err != nil {
		t.Fatal(err.Error())
	}

	keyExists, err := rdr.Exists(keys[0])
	if err != nil {
		t.Fatal(err.Error())
	}
	if !keyExists {
		t.Fatalf("expected key to exist: %s", string(keys[0]))
	}

	keyExists, err = rdr.Exists([]byte("does-not-exist"))
	if err != nil {
		t.Fatal(err.Error())
	}
	if keyExists {
		t.Fatal("expected key to not exist")
	}

	for i := range keys {
		data, found, err := rdr.Get(keys[i])
		if err != nil {
			t.Fatal(err.Error())
		}
		if !found {
			t.Fatalf("expected key to exist: %s", string(keys[i]))
		}
		if !bytes.Equal(data, vals[i]) {
			t.Fatalf("value mismatch %s: got %v expected %v", string(keys[i]), data, vals[i])
		}
	}

	prefixEntry, prefixIdx, err := rdr.SearchIndexEntryWithPrefix([]byte("test-"), false)
	if err != nil {
		t.Fatal(err.Error())
	}
	if prefixIdx != 0 || !bytes.Equal(prefixEntry.GetKey(), []byte("test-1")) {
		t.Fatalf("search prefix last=false failed: %v %v", prefixIdx, string(prefixEntry.GetKey()))
	}

	data, err := rdr.GetWithEntry(prefixEntry, prefixIdx)
	if err != nil {
		t.Fatal(err.Error())
	}
	if !bytes.Equal(data, vals[0]) {
		t.FailNow()
	}

	prefixEntry, prefixIdx, err = rdr.SearchIndexEntryWithPrefix([]byte("test-"), true)
	if err != nil {
		t.Fatal(err.Error())
	}
	if prefixIdx != 2 || !bytes.Equal(prefixEntry.GetKey(), []byte("test-3")) {
		t.FailNow()
	}

	data, err = rdr.GetWithEntry(prefixEntry, prefixIdx)
	if err != nil {
		t.Fatal(err.Error())
	}
	if !bytes.Equal(data, vals[2]) {
		t.FailNow()
	}

	var seenVals int
	err = rdr.ScanPrefix([]byte("test-"), func(key, value []byte) error {
		seenVals++
		if string(key) != "test-"+strconv.Itoa(seenVals) {
			return errors.Errorf("unexpected key: %s", string(key))
		}
		if !bytes.Equal(value, vals[seenVals-1]) {
			return errors.Errorf("unexpected value for %s: %v", string(key), value)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err.Error())
	}

	prefixEntry, prefixIdx, err = rdr.SearchIndexEntryWithPrefix([]byte("test-2b"), false)
	if err != nil {
		t.Fatal(err.Error())
	}
	if prefixIdx != 2 || prefixEntry != nil {
		t.FailNow()
	}

	prefixEntry, prefixIdx, err = rdr.SearchIndexEntryWithPrefix([]byte("test-2b"), true)
	if err != nil {
		t.Fatal(err.Error())
	}
	if prefixIdx != 2 || prefixEntry != nil {
		t.FailNow()
	}

	// . is the next char after -
	prefixEntry, prefixIdx, err = rdr.SearchIndexEntryWithPrefix([]byte("test."), false)
	if err != nil {
		t.Fatal(err.Error())
	}
	if prefixIdx != 3 || prefixEntry != nil {
		t.FailNow()
	}

	// . is the next char after -
	prefixEntry, prefixIdx, err = rdr.SearchIndexEntryWithPrefix([]byte("test."), true)
	if err != nil {
		t.Fatal(err.Error())
	}
	if prefixIdx != 3 || prefixEntry != nil {
		t.FailNow()
	}

	prefixEntry, prefixIdx, err = rdr.SearchIndexEntryWithPrefix([]byte("test-1b"), false)
	if err != nil {
		t.Fatal(err.Error())
	}
	if prefixIdx != 1 || prefixEntry != nil {
		t.FailNow()
	}
}

func TestKvStoreEmpty(t *testing.T) {
	var buf bytes.Buffer
	err := Write(&buf, nil, nil)
	if err != nil {
		t.Fatal(err.Error())
	}

	bufReader := bytes.NewReader(buf.Bytes())
	rdr, err := BuildReader(bufReader, uint64(buf.Len())) //nolint:gosec
	if err != nil {
		t.Fatal(err.Error())
	}

	ent, err := rdr.ReadIndexEntry(0)
	if err == nil || ent != nil {
		t.FailNow()
	}

	// verify that no keys exist
	keyExists, err := rdr.Exists([]byte("test"))
	if err != nil {
		t.Fatal(err.Error())
	}
	if keyExists {
		t.Fatal("expected no keys to exist")
	}

	err = rdr.ScanPrefix(nil, func(key, value []byte) error {
		return errors.New("expected no keys to exist")
	})
	if err != nil {
		t.Fatal(err.Error())
	}
}

func TestIndexTailReader(t *testing.T) {
	var buf bytes.Buffer
	keys := [][]byte{
		[]byte("test-1"),
		[]byte("test-2"),
		[]byte("test-3"),
	}
	vals := [][]byte{
		[]byte("val-1"),
		[]byte("val-2"),
		[]byte("val-3"),
	}
	var index int
	err := Write(&buf, keys, func(wr io.Writer, key []byte) (uint64, error) {
		nw, err := wr.Write(vals[index])
		if err != nil {
			return 0, err
		}
		index++
		return uint64(nw), nil //nolint:gosec
	})
	if err != nil {
		t.Fatal(err.Error())
	}

	fileSize := uint64(buf.Len()) //nolint:gosec
	full := bytes.NewReader(buf.Bytes())
	tailStart, tail, err := ReadIndexTail(full, fileSize)
	if err != nil {
		t.Fatal(err.Error())
	}
	if tailStart == 0 || len(tail) == 0 {
		t.Fatalf("expected non-empty tail after values, got start=%d len=%d", tailStart, len(tail))
	}
	if len(tail) >= buf.Len() {
		t.Fatalf("tail length %d should be smaller than file length %d", len(tail), buf.Len())
	}
	trimStart, trimmed, err := TrimIndexTail(buf.Bytes()[tailStart-1:], fileSize)
	if err != nil {
		t.Fatal(err.Error())
	}
	if trimStart != tailStart {
		t.Fatalf("trimmed tail start = %d, want %d", trimStart, tailStart)
	}
	if !bytes.Equal(trimmed, tail) {
		t.Fatal("trimmed suffix did not match exact tail")
	}

	rdr, err := BuildReaderWithIndexTail(tail, fileSize)
	if err != nil {
		t.Fatal(err.Error())
	}
	if rdr.Size() != uint64(len(keys)) {
		t.Fatalf("tail reader size = %d, want %d", rdr.Size(), len(keys))
	}
	for i, key := range keys {
		entry, idx, err := rdr.SearchIndexEntryWithKey(key)
		if err != nil {
			t.Fatal(err.Error())
		}
		if entry == nil {
			t.Fatalf("expected key %s in tail index", string(key))
		}
		if idx != i {
			t.Fatalf("index for %s = %d, want %d", string(key), idx, i)
		}
		if entry.GetOffset() >= tailStart {
			t.Fatalf("entry %s offset %d should point before tail start %d", string(key), entry.GetOffset(), tailStart)
		}
	}

	if _, _, err := rdr.Get(keys[0]); err == nil {
		t.Fatal("expected value read from tail-only reader to fail")
	}
}

func TestIndexTailReaderEmpty(t *testing.T) {
	var buf bytes.Buffer
	if err := Write(&buf, nil, nil); err != nil {
		t.Fatal(err.Error())
	}
	fileSize := uint64(buf.Len()) //nolint:gosec
	tailStart, tail, err := ReadIndexTail(bytes.NewReader(buf.Bytes()), fileSize)
	if err != nil {
		t.Fatal(err.Error())
	}
	if tailStart != 0 {
		t.Fatalf("empty tail start = %d, want 0", tailStart)
	}
	rdr, err := BuildReaderWithIndexTail(tail, fileSize)
	if err != nil {
		t.Fatal(err.Error())
	}
	if rdr.Size() != 0 {
		t.Fatalf("empty tail reader size = %d, want 0", rdr.Size())
	}
}

func TestMaxIndexTailSize(t *testing.T) {
	size, err := MaxIndexTailSize(3)
	if err != nil {
		t.Fatal(err.Error())
	}
	want := uint64(8 + 3*(maxIndexEntrySize+10+8))
	if size != want {
		t.Fatalf("MaxIndexTailSize = %d, want %d", size, want)
	}
}

func TestWriter(t *testing.T) {
	var buf bytes.Buffer
	keys := [][]byte{
		[]byte("test-2"),
		[]byte("test-3"),
		[]byte("test-1"),
	}
	vals := [][]byte{
		[]byte("val-2"),
		[]byte("val-3"),
		[]byte("val-1"),
	}

	// we write the keys in the above order, use that here:
	wr := NewWriter(&buf)
	for i, key := range keys {
		if err := wr.WriteValue(key, bytes.NewReader(vals[i])); err != nil {
			t.Fatal(err.Error())
		}
	}

	// The first value reaches to the end of the second, written after it.
	if err := wr.SetReach(0, wr.GetPos()-uint64(len(vals[2]))); err != nil {
		t.Fatal(err.Error())
	}
	if err := wr.SetReach(wr.Len(), 1); err == nil {
		t.Fatal("expected a reach for an unwritten value to fail")
	}

	if err := wr.Close(); err != nil {
		t.Fatal(err.Error())
	}

	bufReader := bytes.NewReader(buf.Bytes())
	rdr, err := BuildReader(bufReader, uint64(buf.Len())) //nolint:gosec
	if err != nil {
		t.Fatal(err.Error())
	}

	// The reach reads back from the index; a value without one reads zero.
	reachEntry, _, err := rdr.SearchIndexEntryWithKey(keys[0])
	if err != nil {
		t.Fatal(err.Error())
	}
	if want := uint64(len(vals[0]) + len(vals[1])); reachEntry.GetReach() != want {
		t.Fatalf("reach: got %d expected %d", reachEntry.GetReach(), want)
	}
	plainEntry, _, err := rdr.SearchIndexEntryWithKey(keys[1])
	if err != nil {
		t.Fatal(err.Error())
	}
	if plainEntry.GetReach() != 0 {
		t.Fatalf("reach of a value without one: got %d", plainEntry.GetReach())
	}

	// A reach past the values' end fails the close.
	bad := NewWriter(&bytes.Buffer{})
	if err := bad.WriteValue(keys[0], bytes.NewReader(vals[0])); err != nil {
		t.Fatal(err.Error())
	}
	if err := bad.SetReach(0, bad.GetPos()+1); err != nil {
		t.Fatal(err.Error())
	}
	if err := bad.Close(); err == nil {
		t.Fatal("expected a reach past the values to fail the close")
	}

	keyExists, err := rdr.Exists(keys[0])
	if err != nil {
		t.Fatal(err.Error())
	}
	if !keyExists {
		t.Fatalf("expected key to exist: %s", string(keys[0]))
	}

	keyExists, err = rdr.Exists([]byte("does-not-exist"))
	if err != nil {
		t.Fatal(err.Error())
	}
	if keyExists {
		t.Fatal("expected key to not exist")
	}

	for i, key := range keys {
		data, found, err := rdr.Get(key)
		if err != nil {
			t.Fatal(err.Error())
		}
		if !found {
			t.Fatalf("expected key to exist: %s", string(keys[i]))
		}
		if !bytes.Equal(data, vals[i]) {
			t.Fatalf("value mismatch %s: got %v expected %v", string(keys[i]), data, vals[i])
		}
	}

	prefixEntry, prefixIdx, err := rdr.SearchIndexEntryWithPrefix([]byte("test-"), false)
	if err != nil {
		t.Fatal(err.Error())
	}
	if prefixIdx != 0 || !bytes.Equal(prefixEntry.GetKey(), []byte("test-1")) {
		t.Fatalf("search prefix last=false failed: %v %v", prefixIdx, string(prefixEntry.GetKey()))
	}
}

type countingWriter struct {
	buf    bytes.Buffer
	writes int
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes++
	return w.buf.Write(p)
}

func buildBenchKVFile(b *testing.B, count int) ([]byte, [][]byte) {
	b.Helper()
	var buf bytes.Buffer
	wr := NewWriter(&buf)
	keys := make([][]byte, count)
	val := bytes.Repeat([]byte("v"), 32)
	for i := range count {
		k := []byte("key-" + strconv.Itoa(100000+i))
		keys[i] = k
		if err := wr.WriteValue(k, bytes.NewReader(val)); err != nil {
			b.Fatal(err)
		}
	}
	if err := wr.Close(); err != nil {
		b.Fatal(err)
	}
	return buf.Bytes(), keys
}

type failWriter struct {
	err error
}

func (w *failWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestWriteIndexBuffered(t *testing.T) {
	const count = 256
	entries := make([]*IndexEntry, count)
	for i := range count {
		entries[i] = &IndexEntry{
			Key:    []byte("key-" + strconv.Itoa(1000+i)),
			Offset: uint64(i * 16),
			Size:   16,
		}
	}

	var cw countingWriter
	if _, err := WriteIndex(&cw, entries, uint64(count*16)); err != nil {
		t.Fatal(err)
	}
	if cw.writes != 1 {
		t.Fatalf("expected buffered WriteIndex to issue 1 write, got %d", cw.writes)
	}

	wantErr := errors.New("flush failed")
	if _, err := WriteIndex(&failWriter{err: wantErr}, entries[:1], 0); !errors.Is(err, wantErr) {
		t.Fatalf("expected flush error %v, got %v", wantErr, err)
	}
}

func TestReaderConcurrentGet(t *testing.T) {
	const count = 128
	var buf bytes.Buffer
	wr := NewWriter(&buf)
	keys := make([][]byte, count)
	for i := range count {
		k := []byte("key-" + strconv.Itoa(1000+i))
		keys[i] = k
		if err := wr.WriteValue(k, bytes.NewReader(k)); err != nil {
			t.Fatal(err)
		}
	}
	if err := wr.Close(); err != nil {
		t.Fatal(err)
	}

	rdr, err := BuildReader(bytes.NewReader(buf.Bytes()), uint64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range count {
				idx := (worker*17 + i) % count
				got, found, err := rdr.Get(keys[idx])
				if err != nil || !found || !bytes.Equal(got, keys[idx]) {
					t.Errorf("worker %d key %q: got=%q found=%v err=%v", worker, keys[idx], got, found, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestWriterGetPosConcurrent(t *testing.T) {
	var buf bytes.Buffer
	wr := NewWriter(&buf)
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range 64 {
			if err := wr.WriteValue([]byte("k-"+strconv.Itoa(i)), bytes.NewReader([]byte("val"))); err != nil {
				t.Errorf("write %d: %v", i, err)
				return
			}
		}
	})
	for range 64 {
		_ = wr.GetPos()
	}
	wg.Wait()
	if err := wr.Close(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkReadIndexEntry(b *testing.B) {
	data, _ := buildBenchKVFile(b, 1024)
	rdr, err := BuildReader(bytes.NewReader(data), uint64(len(data)))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	var i uint64
	for b.Loop() {
		if _, err := rdr.ReadIndexEntry(i % 1024); err != nil {
			b.Fatal(err)
		}
		i++
	}
}

func BenchmarkReaderGet(b *testing.B) {
	data, keys := buildBenchKVFile(b, 1024)
	rdr, err := BuildReader(bytes.NewReader(data), uint64(len(data)))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	var i int
	for b.Loop() {
		key := keys[i%len(keys)]
		i++
		if _, found, err := rdr.Get(key); err != nil || !found {
			b.Fatalf("get failed: found=%v err=%v", found, err)
		}
	}
}

func BenchmarkWriterClose(b *testing.B) {
	const count = 1024
	entries := make([]*IndexEntry, count)
	for i := range count {
		entries[i] = &IndexEntry{
			Key:    []byte("key-" + strconv.Itoa(100000+i)),
			Offset: uint64(i * 32),
			Size:   32,
		}
	}
	var cw countingWriter
	b.ReportAllocs()
	for b.Loop() {
		cw.buf.Reset()
		cw.writes = 0
		if _, err := WriteIndex(&cw, entries, uint64(count*32)); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(cw.writes), "writes/op")
}

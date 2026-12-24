package bitcask

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	kv "github.com/barathraj048/kvgo"
	"github.com/barathraj048/kvgo/internal/kvtest"
	"github.com/barathraj048/kvgo/internal/record"
	"github.com/barathraj048/kvgo/internal/segment"
)

// openBitcask is the kvtest.Opener for this engine. Tiny segments make the
// shared suite rotate constantly, so rotation gets tested for free.
func openBitcask(t *testing.T, dir string) kv.DB {
	t.Helper()
	db, err := Open(dir, kv.Options{SegmentSize: 4 << 10})
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func TestConformance(t *testing.T) { kvtest.Run(t, openBitcask) } // everything from Step 2

// mustOpen opens dir with opts or fails the test.
func mustOpen(t *testing.T, dir string, opts kv.Options) *DB {
	t.Helper()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

// segments returns the paths of the segment files in dir, oldest first.
func segments(t *testing.T, dir string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.seg"))
	if err != nil {
		t.Fatal(err)
	}
	return paths // Glob sorts, and the zero-padded names sort by id
}

// Overwrites keep the newest value, deletes stay deleted, across a reopen.
func TestRestart(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, kv.Options{SegmentSize: 1 << 10})
	const n = 500
	for i := 0; i < n; i++ {
		if err := db.Put(fmt.Appendf(nil, "k%d", i), []byte("old")); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i += 2 {
		if err := db.Put(fmt.Appendf(nil, "k%d", i), []byte("new")); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i += 5 {
		if err := db.Delete(fmt.Appendf(nil, "k%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db = mustOpen(t, dir, kv.Options{SegmentSize: 1 << 10})
	defer db.Close()
	for i := 0; i < n; i++ {
		got, err := db.Get(fmt.Appendf(nil, "k%d", i))
		switch {
		case i%5 == 0:
			if !errors.Is(err, kv.ErrNotFound) {
				t.Fatalf("k%d was deleted, but Get = %q, %v", i, got, err)
			}
		case i%2 == 0:
			if err != nil || string(got) != "new" {
				t.Fatalf("k%d = %q, %v; want the overwrite \"new\"", i, got, err)
			}
		default:
			if err != nil || string(got) != "old" {
				t.Fatalf("k%d = %q, %v; want \"old\"", i, got, err)
			}
		}
	}
}

// Every keydir position points at exactly the record that was written:
// read it straight from the file by offset and decode it.
func TestRecordsReadBackByOffset(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, kv.Options{SegmentSize: 1 << 10})
	defer db.Close()
	want := map[string]string{}
	for i := 0; i < 100; i++ {
		k, v := fmt.Sprintf("key-%d", i), fmt.Sprintf("value-%d", i)
		if err := db.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	for k, v := range want {
		pos := db.keydir[k]
		buf := make([]byte, pos.Len)
		f, err := os.Open(segment.Name(dir, pos.Seg))
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.ReadAt(buf, pos.Off)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		rec, n, err := record.Decode(buf)
		if err != nil || n != int(pos.Len) || string(rec.Key) != k || string(rec.Value) != v || rec.Seq != pos.Seq {
			t.Fatalf("%s at seg %d off %d: got %q=%q seq %d (%d bytes), %v; want %q=%q seq %d",
				k, pos.Seg, pos.Off, rec.Key, rec.Value, rec.Seq, n, err, k, v, pos.Seq)
		}
	}
}

// Writing past SegmentSize starts a second file, and keys in both files
// read back, before and after a reopen.
func TestRotation(t *testing.T) {
	dir := t.TempDir()
	opts := kv.Options{SegmentSize: 256}
	db := mustOpen(t, dir, opts)
	value := make([]byte, 50) // about 80 bytes a record: three per segment
	for i := 0; i < 10; i++ {
		if err := db.Put(fmt.Appendf(nil, "k%d", i), value); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(segments(t, dir)); n < 2 {
		t.Fatalf("%d segment files after writing past SegmentSize; want at least 2", n)
	}
	for _, p := range segments(t, dir) {
		if st, _ := os.Stat(p); st.Size() > opts.SegmentSize {
			t.Fatalf("%s is %d bytes, over SegmentSize %d", p, st.Size(), opts.SegmentSize)
		}
	}
	check := func(when string) {
		for i := 0; i < 10; i++ {
			if _, err := db.Get(fmt.Appendf(nil, "k%d", i)); err != nil {
				t.Fatalf("%s: k%d: %v", when, i, err)
			}
		}
	}
	check("before reopen")
	db.Close()
	db = mustOpen(t, dir, opts)
	defer db.Close()
	check("after reopen")
}

// Ten readers and one writer at once. Run with -race: it fails on any
// unguarded access to the keydir. SyncBatch with a short interval means
// the batch loop is fsyncing in the middle of all this too.
func TestConcurrentReadersAndWriter(t *testing.T) {
	db := mustOpen(t, t.TempDir(), kv.Options{
		SyncMode: kv.SyncBatch, BatchInterval: time.Millisecond, SegmentSize: 16 << 10,
	})
	defer db.Close()
	const writes = 2000
	var wg sync.WaitGroup
	stop := make(chan struct{})
	errs := make(chan error, 11)
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := fmt.Appendf(nil, "k%d", i%writes)
				v, err := db.Get(k)
				if errors.Is(err, kv.ErrNotFound) {
					continue // not written yet
				}
				if err != nil || string(v) != string(k) {
					errs <- fmt.Errorf("Get(%s) = %q, %v", k, v, err)
					return
				}
			}
		}()
	}
	for i := 0; i < writes; i++ {
		k := fmt.Appendf(nil, "k%d", i)
		if err := db.Put(k, k); err != nil {
			errs <- err
			break
		}
	}
	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

// A second Open of the same directory fails while the first is open.
func TestSecondOpenFails(t *testing.T) {
	dir := t.TempDir()
	db := mustOpen(t, dir, kv.Options{})
	if db2, err := Open(dir, kv.Options{}); err == nil {
		db2.Close()
		t.Fatal("second Open of a locked directory succeeded")
	}
	db.Close()
	db = mustOpen(t, dir, kv.Options{}) // and works again once it's closed
	db.Close()
}

// BenchmarkOpen times rebuilding the keydir from 100,000 keys, and reports
// the heap the open DB holds per key. Both numbers go in the README:
//
//	go test -run '^$' -bench Open -benchtime 5x ./bitcask/
func BenchmarkOpen(b *testing.B) {
	const keys = 100_000
	dir := b.TempDir()
	db, err := Open(dir, kv.Options{SyncMode: kv.SyncNever})
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < keys; i++ {
		if err := db.Put(fmt.Appendf(nil, "key-%010d", i), make([]byte, 100)); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		b.Fatal(err)
	}

	var before, after runtime.MemStats
	for b.Loop() {
		b.StopTimer() // the GCs are for the memory number, not part of Open
		runtime.GC()
		runtime.ReadMemStats(&before)
		b.StartTimer()
		db, err := Open(dir, kv.Options{})
		if err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		runtime.GC()
		runtime.ReadMemStats(&after)
		if len(db.keydir) != keys {
			b.Fatalf("keydir has %d keys; want %d", len(db.keydir), keys)
		}
		db.Close()
		b.StartTimer()
	}
	b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/keys, "heap-B/key")
}

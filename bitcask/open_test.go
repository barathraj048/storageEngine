package bitcask

import (
	"errors"
	"fmt"
	"os"
	"testing"

	kv "github.com/barathraj048/kvgo"
	"github.com/barathraj048/kvgo/internal/segment"
)

// newestSegment returns the path of the segment with the highest id.
func newestSegment(t *testing.T, dir string) string {
	t.Helper()
	segs := segments(t, dir)
	if len(segs) == 0 {
		t.Fatal("no segments")
	}
	return segs[len(segs)-1]
}

// putTen writes keys "0" to "9" into a fresh DB in dir and closes it. All
// ten records land in segment 1, the newest live segment.
func putTen(t *testing.T, dir string) {
	t.Helper()
	db := mustOpen(t, dir, kv.Options{})
	for i := 0; i < 10; i++ {
		if err := db.Put([]byte(fmt.Sprint(i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// A crash mid-append leaves part of the last record. Open cuts it off, and
// every earlier record still reads.
func TestTornTailIsRepaired(t *testing.T) {
	dir := t.TempDir()
	putTen(t, dir)
	last := newestSegment(t, dir)
	st, err := os.Stat(last)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(last, st.Size()-3); err != nil { // tear record "9"
		t.Fatal(err)
	}

	db, err := Open(dir, kv.Options{})
	if err != nil {
		t.Fatalf("reopen after torn tail: %v", err)
	}
	defer db.Close()
	for i := 0; i < 9; i++ {
		if _, err := db.Get([]byte(fmt.Sprint(i))); err != nil {
			t.Fatalf("key %d lost: %v", i, err)
		}
	}
	if _, err := db.Get([]byte("9")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("torn record came back: %v", err)
	}
	// The file was really cut back to the end of record "8".
	want := st.Size() - int64(db.keydir["8"].Len) // records "8" and "9" are the same size
	if st2, _ := os.Stat(last); st2.Size() != want {
		t.Fatalf("torn segment is %d bytes after repair; want %d", st2.Size(), want)
	}
}

// A crash while Open was creating a segment leaves a file shorter than its
// header. Open removes it, and the Open after that still works: this is
// the bug the crash harness found.
func TestEmptyNewestSegmentIsRemoved(t *testing.T) {
	dir := t.TempDir()
	putTen(t, dir) // segment 1 holds the data
	stub := segment.Name(dir, 2)
	if err := os.WriteFile(stub, []byte("KVG"), 0o644); err != nil { // 3 of 8 header bytes
		t.Fatal(err)
	}

	for round := 1; round <= 2; round++ {
		db, err := Open(dir, kv.Options{})
		if err != nil {
			t.Fatalf("open %d: %v", round, err)
		}
		if _, err := os.Stat(stub); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("open %d: the incomplete segment is still there (stat err: %v)", round, err)
		}
		for i := 0; i < 10; i++ {
			if _, err := db.Get([]byte(fmt.Sprint(i))); err != nil {
				t.Fatalf("open %d: key %d: %v", round, i, err)
			}
		}
		db.Close()
	}
}

// Damage in a sealed segment is real corruption: Open refuses to start
// rather than guess.
func TestCorruptSealedSegmentFailsOpen(t *testing.T) {
	dir := t.TempDir()
	putTen(t, dir)
	db := mustOpen(t, dir, kv.Options{}) // starts segment 2, which seals segment 1
	db.Close()

	path := segment.Name(dir, 1)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[segment.HeaderSize+30] ^= 0xFF // a byte inside the second record
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	db, err = Open(dir, kv.Options{})
	if err == nil {
		db.Close()
		t.Fatal("Open succeeded on a corrupt sealed segment")
	}
	if !errors.Is(err, kv.ErrCorrupt) {
		t.Fatalf("Open err = %v; want ErrCorrupt", err)
	}
	t.Logf("Open said: %v", err)
}

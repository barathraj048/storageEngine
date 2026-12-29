package segment

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/barathraj048/kvgo/internal/record"
)

// A new segment holds exactly the 8-byte header, and the same id cannot be
// created twice.
func TestCreateWritesHeader(t *testing.T) {
	dir := t.TempDir()
	w, err := Create(dir, 1, KindLive)
	if err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()

	got, err := os.ReadFile(Name(dir, 1))
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{'K', 'V', 'G', 'O', 1, 0, 0, 0}
	if !bytes.Equal(got, want) {
		t.Fatalf("header = %x, want %x", got, want)
	}
	if _, err := Create(dir, 1, KindLive); err == nil {
		t.Fatal("created the same segment twice")
	}
}

// Append returns the offset each write starts at.
func TestAppendReturnsOffsets(t *testing.T) {
	w, err := Create(t.TempDir(), 1, KindLive)
	if err != nil {
		t.Fatal(err)
	}
	defer w.f.Close()

	first, err := w.Append([]byte("hello"))
	if err != nil || first != 8 {
		t.Fatalf("first append: offset %d, err %v; want offset 8", first, err)
	}
	second, err := w.Append([]byte("hi"))
	if err != nil || second != 13 {
		t.Fatalf("second append: offset %d, err %v; want offset 13", second, err)
	}
}

// A failed append is sticky: a later Sync returns the same stored error.
func TestAppendAfterFailureStaysFailed(t *testing.T) {
	w, err := Create(t.TempDir(), 1, KindLive)
	if err != nil {
		t.Fatal(err)
	}
	w.f.Close() // simulate the disk going away under us

	_, appendErr := w.Append([]byte("x"))
	if appendErr == nil {
		t.Fatal("append to a closed file succeeded")
	}
	// != on purpose: it must be the very same stored error.
	if syncErr := w.Sync(); syncErr != appendErr {
		t.Fatalf("Sync returned %v; want the stored error %v", syncErr, appendErr)
	}
}

// writeSegment writes n records to a fresh segment, closes it, and returns
// its path and the offset each record ends at.
func writeSegment(t *testing.T, n int) (string, []int64) {
	t.Helper()
	dir := t.TempDir()
	w, err := Create(dir, 1, KindLive)
	if err != nil {
		t.Fatal(err)
	}
	var ends []int64
	for i := 0; i < n; i++ {
		r := record.Record{Seq: uint64(i + 1), Key: []byte(fmt.Sprintf("key-%d", i)), Value: []byte("value")}
		if _, err := w.Append(record.Encode(nil, r)); err != nil {
			t.Fatal(err)
		}
		ends = append(ends, w.Size())
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return Name(dir, 1), ends
}

// scanAll runs Scan and collects the sequence numbers it hands over.
func scanAll(path string) ([]uint64, int64, error) {
	var seqs []uint64
	end, err := Scan(path, func(off int64, r record.Record) error {
		seqs = append(seqs, r.Seq)
		return nil
	})
	return seqs, end, err
}

func TestScanCleanFile(t *testing.T) {
	path, ends := writeSegment(t, 5)
	seqs, end, err := scanAll(path)
	if err != nil || len(seqs) != 5 || end != ends[4] {
		t.Fatalf("got %d records, end %d, err %v; want 5, %d, nil", len(seqs), end, err, ends[4])
	}
	for i, s := range seqs {
		if s != uint64(i+1) {
			t.Fatalf("record %d has seq %d", i, s)
		}
	}
}

func TestScanEmptySegment(t *testing.T) {
	path, _ := writeSegment(t, 0)
	seqs, end, err := scanAll(path)
	if err != nil || len(seqs) != 0 || end != HeaderSize {
		t.Fatalf("got %d records, end %d, err %v; want 0, %d, nil", len(seqs), end, err, HeaderSize)
	}
}

// Cut the file at every byte inside the last record: Scan must return the
// first four records and stop exactly where the fifth one starts.
func TestScanTornTailAtEveryLength(t *testing.T) {
	path, ends := writeSegment(t, 5)
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for cut := ends[3] + 1; cut < ends[4]; cut++ {
		if err := os.WriteFile(path, full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		seqs, end, err := scanAll(path)
		if !errors.Is(err, ErrTorn) || len(seqs) != 4 || end != ends[3] {
			t.Fatalf("cut at %d: got %d records, end %d, err %v; want 4, %d, ErrTorn",
				cut, len(seqs), end, err, ends[3])
		}
	}
}

func TestScanShortFileHeaderIsTorn(t *testing.T) {
	path, _ := writeSegment(t, 0)
	if err := os.Truncate(path, 3); err != nil {
		t.Fatal(err)
	}
	if _, end, err := scanAll(path); !errors.Is(err, ErrTorn) || end != 0 {
		t.Fatalf("got end %d, err %v; want 0, ErrTorn", end, err)
	}
}

func TestScanRejectsForeignFile(t *testing.T) {
	path := t.TempDir() + "/not-a-segment"
	if err := os.WriteFile(path, []byte("hello, this is not kvgo"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, err := scanAll(path)
	if err == nil || errors.Is(err, ErrTorn) {
		t.Fatalf("got %v; want a plain error, not ErrTorn", err)
	}
}

// Damage in the middle looks the same as a torn tail to Scan: it stops at
// the bad record even though later records are fine. The caller decides.
func TestScanStopsAtMiddleDamage(t *testing.T) {
	path, ends := writeSegment(t, 5)
	full, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	full[ends[1]+record.HeaderSize] ^= 0xFF // a byte inside record 3's key
	if err := os.WriteFile(path, full, 0o644); err != nil {
		t.Fatal(err)
	}
	seqs, end, err := scanAll(path)
	if !errors.Is(err, ErrTorn) || len(seqs) != 2 || end != ends[1] {
		t.Fatalf("got %d records, end %d, err %v; want 2, %d, ErrTorn", len(seqs), end, err, ends[1])
	}
}

// An error from fn stops the scan and comes back unchanged.
func TestScanStopsOnCallbackError(t *testing.T) {
	path, ends := writeSegment(t, 5)
	stop := errors.New("stop")
	calls := 0
	end, err := Scan(path, func(off int64, r record.Record) error {
		calls++
		if calls == 2 {
			return stop
		}
		return nil
	})
	if err != stop || calls != 2 || end != ends[0] {
		t.Fatalf("got calls %d, end %d, err %v; want 2, %d, stop", calls, end, err, ends[0])
	}
}

func TestCreateTemp(t *testing.T) {
	dir := t.TempDir()
	w, err := CreateTemp(dir, 7, KindCompacted)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := w.Append(record.Encode(nil, record.Record{Seq: 1, Key: []byte("k"), Value: []byte("v")})); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(Name(dir, 7)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("CreateTemp made the final name: stat err = %v", err)
	}
	if err = os.Rename(TempName(dir, 7), Name(dir, 7)); err != nil {
		t.Fatal(err)
	}
	seqs, _, err := scanAll(Name(dir, 7))
	if err != nil || len(seqs) != 1 {
		t.Fatalf("renamed segment: %d records, %v; want 1, nil", len(seqs), err)
	}
	hdr, _ := os.ReadFile(Name(dir, 7))
	if hdr[5] != KindCompacted {
		t.Fatalf("kind byte = %d; want KindCompacted", hdr[5])
	}
}

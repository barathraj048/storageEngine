package segment

import (
	"bytes"
	"os"
	"testing"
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

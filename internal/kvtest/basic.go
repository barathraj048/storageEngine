package kvtest

import (
	"bytes"
	"errors"
	"testing"

	kv "github.com/barathraj048/kvgo"
)

// testPutThenGet checks the simplest promise: what you Put, you Get back,
// and a key that was never written is ErrNotFound.
func testPutThenGet(t *testing.T, open Opener) {
	db := open(t, t.TempDir())
	defer db.Close()

	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	got, err := db.Get([]byte("a"))
	if err != nil || string(got) != "1" {
		t.Fatalf("Get(a) = %q, %v; want \"1\", nil", got, err)
	}
	if _, err := db.Get([]byte("missing")); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("Get(missing) err = %v; want ErrNotFound", err)
	}
}

// testEmptyValue checks that an empty value is a real value, not a delete,
// and that it survives a reopen.
func testEmptyValue(t *testing.T, open Opener) {
	dir := t.TempDir()
	db := open(t, dir)
	if err := db.Put([]byte("k"), []byte{}); err != nil {
		t.Fatal(err)
	}
	check := func(when string) {
		got, err := db.Get([]byte("k"))
		if err != nil || got == nil || len(got) != 0 {
			t.Fatalf("%s: Get(k) = %#v, %v; want empty non-nil slice, nil", when, got, err)
		}
	}
	check("before reopen")
	db.Close()
	db = open(t, dir)
	defer db.Close()
	check("after reopen")
}

// testTooLarge checks that oversized keys and values are refused up front.
func testTooLarge(t *testing.T, open Opener) {
	db := open(t, t.TempDir())
	defer db.Close()

	bigKey := bytes.Repeat([]byte("k"), kv.MaxKeySize+1)
	if err := db.Put(bigKey, []byte("v")); !errors.Is(err, kv.ErrTooLarge) {
		t.Fatalf("Put(big key) err = %v; want ErrTooLarge", err)
	}
	bigValue := make([]byte, kv.MaxValueSize+1)
	if err := db.Put([]byte("k"), bigValue); !errors.Is(err, kv.ErrTooLarge) {
		t.Fatalf("Put(big value) err = %v; want ErrTooLarge", err)
	}
	if err := db.Delete(bigKey); !errors.Is(err, kv.ErrTooLarge) {
		t.Fatalf("Delete(big key) err = %v; want ErrTooLarge", err)
	}
}

// testClosed checks that every call after Close, a second Close included,
// returns ErrClosed.
func testClosed(t *testing.T, open Opener) {
	db := open(t, t.TempDir())
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	k := []byte("k")
	calls := map[string]error{
		"Put":    db.Put(k, k),
		"Delete": db.Delete(k),
		"Sync":   db.Sync(),
		"Close":  db.Close(),
	}
	_, calls["Get"] = db.Get(k)
	for name, err := range calls {
		if !errors.Is(err, kv.ErrClosed) {
			t.Errorf("%s after Close: err = %v; want ErrClosed", name, err)
		}
	}
}

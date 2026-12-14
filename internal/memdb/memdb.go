// Package memdb is an in-memory kv.DB, so simple it is obviously right.
// It exists to test the test suite before the suite judges real engines.
package memdb

import (
	"slices"
	"sync"

	kv "github.com/barathraj048/kvgo"
)

// DB keeps everything in a map. Data does not survive the process, but it
// survives Close and reopen through the same Store.
type DB struct {
	mu     sync.Mutex
	data   map[string][]byte
	closed bool
}

// Store holds the data of every directory, so "reopening" dir gives back
// what was there. Tests share one Store per test.
type Store struct {
	mu   sync.Mutex
	dirs map[string]map[string][]byte
}

// Open returns a DB for dir, holding whatever an earlier DB on dir left.
func (s *Store) Open(dir string) *DB {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dirs == nil {
		s.dirs = map[string]map[string][]byte{}
	}
	if s.dirs[dir] == nil {
		s.dirs[dir] = map[string][]byte{}
	}
	return &DB{data: s.dirs[dir]}
}

func check(key, value []byte) error {
	if len(key) > kv.MaxKeySize || len(value) > kv.MaxValueSize {
		return kv.ErrTooLarge
	}
	return nil
}

func (db *DB) Put(key, value []byte) error {
	if err := check(key, value); err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return kv.ErrClosed
	}
	db.data[string(key)] = append([]byte{}, value...) // copy in
	return nil
}

func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, kv.ErrClosed
	}
	v, ok := db.data[string(key)]
	if !ok {
		return nil, kv.ErrNotFound
	}
	return append([]byte{}, v...), nil // copy out, never nil
}

func (db *DB) Delete(key []byte) error {
	if err := check(key, nil); err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return kv.ErrClosed
	}
	delete(db.data, string(key))
	return nil
}

// Scan snapshots the keys in [start, end) and returns them sorted.
func (db *DB) Scan(start, end []byte) (kv.Iterator, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil, kv.ErrClosed
	}
	it := &iter{pos: -1}
	for k := range db.data {
		if (start == nil || k >= string(start)) && (end == nil || k < string(end)) {
			it.keys = append(it.keys, k)
		}
	}
	slices.Sort(it.keys) // Go compares strings byte by byte, like bytes.Compare
	for _, k := range it.keys {
		it.vals = append(it.vals, append([]byte{}, db.data[k]...))
	}
	return it, nil
}

func (db *DB) Compact() error { return db.ifOpen() }
func (db *DB) Sync() error    { return db.ifOpen() }
func (db *DB) Stats() kv.Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	var s kv.Stats
	for k, v := range db.data {
		s.LiveBytes += int64(len(k) + len(v))
	}
	return s
}

func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return kv.ErrClosed
	}
	db.closed = true
	return nil
}

func (db *DB) ifOpen() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return kv.ErrClosed
	}
	return nil
}

type iter struct {
	keys []string
	vals [][]byte
	pos  int
}

func (it *iter) Next() bool    { it.pos++; return it.pos < len(it.keys) }
func (it *iter) Key() []byte   { return []byte(it.keys[it.pos]) }
func (it *iter) Value() []byte { return it.vals[it.pos] }
func (it *iter) Err() error    { return nil }
func (it *iter) Close() error  { return nil }

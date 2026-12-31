package bitcask

import (
	"fmt"
	"os"
	"sync"

	kv "github.com/barathraj048/kvgo"
	"github.com/barathraj048/kvgo/internal/fsutil"
	"github.com/barathraj048/kvgo/internal/record"
	"github.com/barathraj048/kvgo/internal/segment"
)

type Pos struct {
	Off int64  // offset of the record header
	Seq uint64 // sequence number of the record
	Seg uint32 // segment id, from the file name
	Len uint32 // header + key + value
}

type DB struct {
	dir  string
	opts kv.Options
	lock *os.File

	//DB read
	writeMu sync.Mutex
	active  *segment.Writer
	seq     uint64
	nextId  uint32
	buf     []byte
	closed  bool
	err     error
	loop    *segment.Loop

	//DB write
	mu        sync.RWMutex
	keydir    map[string]Pos
	readers   map[uint32]*segReader
	liveBytes int64 //total byte sys with kkey + val
	diskBytes int64 //sum of all segment (include garbage)

	compactMu sync.Mutex
	compactCh chan struct{}
	done      chan struct{}
	wg        sync.WaitGroup
	hinted    int
}

// The compiler checks that *DB has every method of kv.DB.
var _ kv.DB = (*DB)(nil)

func (db *DB) Put(key, val []byte) error {
	return db.write(record.KindPut, key, val)
}

// Delete removes key by writing a tombstone, even if the key does not exist.
func (db *DB) Delete(key []byte) error {
	return db.write(record.KindDelete, key, nil)
}

func (db *DB) write(kind record.Kind, key, val []byte) error {
	if len(key) > kv.MaxKeySize || len(val) > kv.MaxValueSize {
		return kv.ErrTooLarge
	}
	db.writeMu.Lock()
	defer db.writeMu.Unlock()

	if db.closed {
		return kv.ErrClosed
	}
	if db.err != nil {
		return db.err
	}

	db.seq++
	db.buf = record.Encode(db.buf[:0], record.Record{Seq: db.seq, Kind: kind, Key: key, Value: val})
	rotated := false
	if int64(len(db.buf))+db.active.Size() > db.opts.SegmentSize {
		if err := db.rotate(); err != nil {
			return db.fail(err)
		}
		rotated = true
	}

	off, err := db.active.Append(db.buf)
	if err != nil {
		return db.fail(err)
	}
	if db.opts.SyncMode == kv.SyncAlways {
		if err := db.active.Sync(); err != nil {
			return db.fail(err)
		}
	}
	n := int64(len(db.buf))
	//saved then Log
	db.mu.Lock()
	curr := db.readers[db.active.ID()]
	curr.size += n
	db.diskBytes += n
	if old, ok := db.keydir[string(key)]; ok {
		db.liveBytes += -int64(old.Len) + record.HeaderSize
		db.readers[old.Seg].live -= int64(old.Len)
	}
	if kind == record.KindPut {
		db.keydir[string(key)] = Pos{Off: off, Seq: db.seq, Seg: db.active.ID(), Len: uint32(n)}
		db.liveBytes += int64(len(key) + len(val))
		curr.live += n
	} else {
		delete(db.keydir, string(key))
	}
	if rotated && db.needCompaction() {
		db.nudge()
	}
	db.mu.Unlock()
	return nil
}

func (db *DB) fail(err error) error {
	if db.err == nil {
		db.err = fmt.Errorf("kv : writes disabled after an error ,reopen and recovery: %w", err)
	}
	return db.err
}

func (db *DB) rotate() error {
	next := db.nextId
	if err := db.active.Close(); err != nil {
		return err
	}
	w, err := segment.Create(db.dir, next, segment.KindLive)
	if err != nil {
		return err
	}

	if err = fsutil.SyncDir(db.dir); err != nil {
		w.Close()
		return err
	}

	r, err := openReader(segment.Name(db.dir, next))
	if err != nil {
		w.Close()
		return err
	}
	db.nextId++
	db.active = w
	db.mu.Lock()
	r.size = segment.HeaderSize
	db.readers[next] = r
	db.diskBytes += segment.HeaderSize
	db.mu.Unlock()
	return nil
}

type syncActive struct {
	db *DB
}

func (s *syncActive) Sync() error {
	if err := s.db.active.Sync(); err != nil {
		return s.db.fail(err)
	}
	return nil
}

func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	if db.readers == nil {
		db.mu.RUnlock()
		return nil, kv.ErrClosed
	}

	pos, ok := db.keydir[string(key)]
	var r *segReader
	if ok {
		r = db.readers[pos.Seg]
		r.acquire()
	}

	db.mu.RUnlock()
	if !ok {
		return nil, kv.ErrNotFound
	}
	defer r.release()
	buf := make([]byte, pos.Len)
	if _, err := r.f.ReadAt(buf, pos.Off); err != nil {
		return nil, fmt.Errorf("segment %d offset %d: error %w", pos.Seg, pos.Off, err)
	}

	rec, _, err := record.Decode(buf)
	if err != nil {
		return nil, fmt.Errorf("%w: segment %d offset %d: %w", kv.ErrCorrupt, pos.Seg, pos.Off, err)
	}
	if string(rec.Key) != string(key) {
		return nil, fmt.Errorf("%w: segment %d offset %d holds the wrong key", kv.ErrCorrupt, pos.Seg, pos.Off)
	}
	if rec.Value == nil {
		rec.Value = []byte{}
	}

	return rec.Value, nil
}

// Scan is not supported: the keydir is a hash map, so keys have no order.
func (db *DB) Scan(start, end []byte) (kv.Iterator, error) {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.closed {
		return nil, kv.ErrClosed
	}
	return nil, kv.ErrUnsupported
}

// Compact is not built yet: Step 6 adds it. Until then it reports
// ErrUnsupported rather than pretending to reclaim space.
// func (db *DB) Compact() error {
// 	db.writeMu.Lock()
// 	defer db.writeMu.Unlock()
// 	if db.closed {
// 		return kv.ErrClosed
// 	}
// 	return kv.ErrUnsupported
// }

// Sync fsyncs the active segment, whatever the SyncMode. Sealed segments
// were fsynced when they were sealed.
func (db *DB) Sync() error {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.closed {
		return kv.ErrClosed
	}
	if db.err != nil {
		return db.err
	}
	if err := db.active.Sync(); err != nil {
		return db.fail(err)
	}
	return nil
}

func (db *DB) Stats() kv.Stats {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return kv.Stats{LiveBytes: db.liveBytes, DiskBytes: db.diskBytes, Files: len(db.readers)}
}

func (db *DB) Close() error {
	db.writeMu.Lock()
	if db.closed {
		db.writeMu.Unlock()
		return kv.ErrClosed
	}
	db.closed = true
	db.writeMu.Unlock()

	close(db.done)
	db.wg.Wait()

	var firstErr error
	if db.loop != nil {
		firstErr = db.loop.Stop()
	}
	db.compactMu.Lock()
	db.compactMu.Unlock()

	db.writeMu.Lock()
	if err := db.active.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if db.err != nil {
		firstErr = db.err
	}
	db.writeMu.Unlock()

	db.mu.Lock()
	for _, r := range db.readers {
		r.release()
	}
	db.readers, db.keydir = nil, nil
	db.mu.Unlock()

	if err := db.lock.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

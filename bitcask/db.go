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
	off int64  //offset of the record
	seq uint64 //sequence is a number the increment in every operation
	seg uint32 //segement denotes the id in file
	len uint32 //lenght reprsent header + key + val
}

type Db struct {
	dir  string
	opts kv.Options
	lock *os.File

	//Db read
	writeMu sync.Mutex
	active  *segment.Writer
	seq     uint64
	buf     []byte
	closed  bool
	err     error
	loop    *segment.Loop

	//Db write
	mu        sync.RWMutex
	keydir    map[string]Pos
	readers   map[uint32]*SegReader
	liveBytes int64 //total byte sys with kkey + val
	discBytes int64 //sum of all segment (include garbage)
}

func (db *Db) Put(key, val []byte) error {
	return db.write(record.KindPut, key, val)
}

func (db *Db) delete(key, val []byte) error {
	return db.write(record.KindDelete, key, val)
}

func (db *Db) write(kind record.Kind, key, val []byte) error {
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

	if int64(len(db.buf))+db.active.Size() > db.opts.SegmentSize {
		if err := db.rotate(); err != nil {
			return db.fail(err)
		}
	}

	off, err := db.active.Append(db.buf)
	if err != nil {
		return db.fail(err)
	}

	//saved then Log
	db.mu.Lock()
	db.discBytes += int64(len(db.buf))
	if old, ok := db.keydir[string(key)]; ok {
		db.liveBytes += -int64(old.len) + record.HeaderSize
	}
	if kind == record.KindPut {
		db.keydir[string(key)] = Pos{off: off, seq: db.seq, seg: db.active.ID(), len: uint32(len(db.buf))}
		db.liveBytes += int64(len(key) + len(val))
	} else {
		delete(db.keydir, string(key))
	}
	db.mu.Unlock()
	return nil
}

func (db *Db) fail(err error) error {
	if db.err == nil {
		db.err = fmt.Errorf("kv : writes disabled after an error ,reopen and recovery: %w", err)
	}
	return db.err
}

func (db *Db) rotate() error {
	next := db.active.ID() + 1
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
		return err
	}

	db.active = w
	db.mu.Lock()
	db.readers[next] = r
	db.discBytes += segment.HeaderSize
	db.mu.Unlock()
	return nil
}

type syncActive struct {
	db *Db
}

func (s *syncActive) Sync() error {
	if err := s.db.active.Sync(); err != nil {
		return s.db.fail(err)
	}
	return nil
}

func (db *Db) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	if db.readers == nil {
		db.mu.RUnlock()
		return nil, kv.ErrClosed
	}

	pos, ok := db.keydir[string(key)]
	var r *SegReader
	if ok {
		r = db.readers[uint32(pos.seq)]
		r.acquire()
	}

	db.mu.RUnlock()
	if !ok {
		return nil, kv.ErrNotFound
	}
	defer r.release()
	buf := make([]byte, pos.len)
	if _, err := r.F.ReadAt(buf, pos.off); err != nil {
		return nil, fmt.Errorf("segment %d offset %d: error %w", pos.seg, pos.off, err)
	}

	rec, _, err := record.Decode(buf)
	if err != nil {
		return nil, fmt.Errorf("%w: segment %d offset %d: %w", kv.ErrCorrupt, pos.seg, pos.off, err)
	}
	if string(rec.Key) != string(key) {
		return nil, fmt.Errorf("%w:Segment %d offset %d the wroung key ", kv.ErrCorrupt, pos.seg, pos.off)
	}
	if rec.Value == nil {
		rec.Value = []byte{}
	}

	return rec.Value, nil
}

func (db *Db) Stats() kv.Stats {
	db.mu.RLock()
	defer db.mu.Unlock()
	return kv.Stats{LiveBytes: db.liveBytes, DiskBytes: db.discBytes, Files: len(db.readers)}
}

func (db *Db) Close() error {
	db.writeMu.Lock()
	if db.closed {
		db.writeMu.Unlock()
		return kv.ErrClosed
	}
	db.closed = true
	db.writeMu.Unlock()

	var firstErr error
	if db.loop != nil {
		firstErr = db.loop.Stop()
	}

	db.writeMu.Lock()
	if err := db.active.Close(); err != nil {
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

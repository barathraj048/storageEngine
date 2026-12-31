package bitcask

import (
	"errors"
	"fmt"
	"log"
	"os"
	"slices"

	kv "github.com/barathraj048/kvgo"
	"github.com/barathraj048/kvgo/internal/fsutil"
	"github.com/barathraj048/kvgo/internal/record"
	"github.com/barathraj048/kvgo/internal/segment"
)

var (
	testHookAfterTmp         func()
	testHookAfterRename      func()
	testHookAfterHint        func()
	testHookAfterFirstDelete func()
)

func runHook(hook func()) {
	if hook != nil {
		hook()
	}
}

func (db *DB) Compact() error {
	db.compactMu.Lock()
	defer db.compactMu.Unlock()
	return db.compact()
}

func (db *DB) compact() error {
	inputs, err := db.sealAll()
	if err != nil {
		return err
	}
	c := compaction{db: db}
	for _, id := range inputs {
		select {
		case <-db.done:
			return c.abort(kv.ErrClosed)
		default:
		}
		if err := c.copyLive(id); err != nil {
			return c.abort(err)
		}
	}
	if c.w != nil {
		if err := c.install(); err != nil {
			return c.abort(err)
		}
	}
	return db.dropSegments(inputs)
}

func (db *DB) sealAll() ([]uint32, error) {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.closed {
		return nil, kv.ErrClosed
	}
	if db.err != nil {
		return nil, db.err
	}
	if db.active.Size() > segment.HeaderSize {
		if err := db.rotate(); err != nil {
			return nil, db.fail(err)
		}
	}
	db.mu.RLock()
	defer db.mu.RUnlock()
	var ids []uint32
	for id := range db.readers {
		if id != db.active.ID() {
			ids = append(ids, id)
		}
	}

	slices.Sort(ids)
	return ids, nil
}

func (db *DB) newID() (uint32, error) {
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	if db.closed {
		return 0, kv.ErrClosed
	}
	id := db.nextId
	db.nextId++
	return id, nil
}

func (db *DB) pointsAt(key []byte, pos Pos) bool {
	db.mu.RLock()
	defer db.mu.RUnlock()
	cur, ok := db.keydir[string(key)]
	return ok && cur == pos
}

func (db *DB) moveIfUnchanged(key string, oldPos, newPos Pos) bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	if curr, ok := db.keydir[key]; ok && curr == oldPos {
		db.keydir[key] = newPos
		db.readers[oldPos.Seg].live -= int64(oldPos.Len)
		db.readers[newPos.Seg].live += int64(newPos.Len)
		return true
	}
	return false
}

type move struct {
	key      string
	from, to Pos
}

type compaction struct {
	db    *DB
	w     *segment.Writer
	hint  []byte
	moves []move
	buf   []byte
}

func (c *compaction) copyLive(id uint32) error {
	path := segment.Name(c.db.dir, id)
	end, err := segment.Scan(path, func(off int64, r record.Record) error {
		from := Pos{Off: off, Seq: r.Seq, Seg: id, Len: uint32(record.HeaderSize + len(r.Key) + len(r.Value))}
		if !c.db.pointsAt(r.Key, from) {
			return nil
		}
		return c.add(r, from)
	})
	if errors.Is(err, segment.ErrTorn) {
		return fmt.Errorf("%w: %s at offset %d:%w", kv.ErrCorrupt, path, end, err)
	}
	return err
}

func (c *compaction) add(r record.Record, from Pos) error {
	c.buf = record.Encode(c.buf[:0], r)
	if c.w != nil && c.w.Size()+int64(len(c.buf)) > c.db.opts.SegmentSize {
		if err := c.install(); err != nil {
			return err
		}
	}
	if c.w == nil {
		id, err := c.db.newID()
		if err != nil {
			return err
		}
		w, err := segment.CreateTemp(c.db.dir, id, segment.KindCompacted)
		if err != nil {
			return err
		}
		c.w = w
	}
	off, err := c.w.Append(c.buf)
	if err != nil {
		return err
	}
	to := Pos{Off: off, Seq: r.Seq, Seg: c.w.ID(), Len: from.Len}
	c.hint = appendHint(c.hint, r.Kind, r.Key, to)
	c.moves = append(c.moves, move{key: string(r.Key), from: from, to: to})
	return nil
}

func (c *compaction) install() error {
	db, w := c.db, c.w
	id := w.ID()
	if err := w.Close(); err != nil {
		return err
	}
	runHook(testHookAfterTmp)
	c.w = nil
	if err := os.Rename(segment.TempName(db.dir, id), segment.Name(db.dir, id)); err != nil {
		os.Remove(segment.TempName(db.dir, id))
		return err
	}
	if err := fsutil.SyncDir(db.dir); err != nil {
		return discard(db.dir, id, err)
	}
	runHook(testHookAfterRename)
	if err := writeHint(hintName(db.dir, id), c.hint); err != nil {
		return discard(db.dir, id, err)
	}
	runHook(testHookAfterHint)
	r, err := openReader(segment.Name(db.dir, id))
	if err != nil {
		return discard(db.dir, id, err)
	}
	r.size = w.Size()
	db.mu.Lock()
	db.readers[id] = r
	db.diskBytes += r.size
	db.mu.Unlock()
	for _, m := range c.moves {
		db.moveIfUnchanged(m.key, m.from, m.to)
	}
	c.hint, c.moves = c.hint[:0], c.moves[:0]
	return nil
}

func (c *compaction) abort(err error) error {
	if c.w != nil {
		c.w.Close()
		os.Remove(segment.TempName(c.db.dir, c.w.ID()))
		c.w = nil
	}
	return err
}

func (db *DB) dropSegments(ids []uint32) error {
	order := make([]uint32, 0, len(ids))
	var live []uint32
	for _, id := range ids {
		kind, err := readKind(segment.Name(db.dir, id))
		if err != nil {
			return err
		}
		if kind == segment.KindCompacted {
			order = append(order, id)
		} else {
			live = append(live, id)
		}
	}
	order = append(order, live...)

	db.mu.Lock()
	dropped := make([]*segReader, 0, len(ids))
	for _, id := range ids {
		r := db.readers[id]
		delete(db.readers, id)
		db.diskBytes -= r.size
		dropped = append(dropped, r)
	}
	db.mu.Unlock()
	defer func() {
		for _, r := range dropped {
			r.release()
		}
	}()

	for i, id := range order {
		if err := os.Remove(hintName(db.dir, id)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := os.Remove(segment.Name(db.dir, id)); err != nil {
			return err
		}
		if err := fsutil.SyncDir(db.dir); err != nil {
			return err
		}
		if i == 0 {
			runHook(testHookAfterFirstDelete)
		}
	}
	return nil
}

func (db *DB) needCompaction() bool {
	var size, live int64
	for id, r := range db.readers {
		if id != db.active.ID() {
			size += r.size
			live += r.live
		}
	}
	return size > 0 && 2*(size-live) > size
}

func (db *DB) nudge() {
	select {
	case db.compactCh <- struct{}{}:
	default:
	}
}

func (db *DB) comactLoop() {
	defer db.wg.Done()
	for {
		select {
		case <-db.done:
			return
		case <-db.compactCh:
			if err := db.Compact(); err != nil && !errors.Is(err, kv.ErrClosed) {
				log.Printf("bitcask: background compaction: %v", err)
			}
		}
	}
}

func discard(dir string, id uint32, err error) error {
	os.Remove(hintName(dir, id))
	os.Remove(segment.Name(dir, id))
	return err
}

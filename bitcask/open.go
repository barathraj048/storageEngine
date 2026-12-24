package bitcask

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	kv "github.com/barathraj048/kvgo"
	"github.com/barathraj048/kvgo/internal/fsutil"
	"github.com/barathraj048/kvgo/internal/record"
	"github.com/barathraj048/kvgo/internal/segment"
)

func Open(dir string, opts kv.Options) (*DB, error) {
	opts = opts.WithDefaults()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	lock, err := fsutil.Lock(dir)
	if err != nil {
		return nil, err
	}
	db := &DB{
		dir:     dir,
		opts:    opts,
		lock:    lock,
		keydir:  map[string]Pos{},
		readers: map[uint32]*segReader{},
	}

	if err = db.load(); err != nil {
		for _, r := range db.readers {
			r.release()
		}
		lock.Close()
		return nil, err
	}

	if opts.SyncMode == kv.SyncBatch {
		db.loop = segment.Start(&db.writeMu, &syncActive{db: db}, opts.BatchInterval)
	}
	return db, nil
}

func (db *DB) load() error {
	ids, err := db.listSegments()
	if err != nil {
		return err
	}
	newestLive, err := db.newestLive(ids)
	if err != nil {
		return err
	}

	type seen struct {
		pos     Pos
		deleted bool
	}
	latest := map[string]seen{}
	var kept []uint32

	for _, id := range ids {
		path := segment.Name(db.dir, id)
		end, err := segment.Scan(path, func(off int64, r record.Record) error {
			n := uint32(record.HeaderSize + len(r.Key) + len(r.Value))
			db.seq = max(db.seq, r.Seq)
			if cur, ok := latest[string(r.Key)]; ok && cur.pos.Seq >= r.Seq {
				return nil // we already hold a newer version: file order doesn't matter
			}
			latest[string(r.Key)] = seen{Pos{Off: off, Seq: r.Seq, Seg: id, Len: n}, r.Kind == record.KindDelete}
			return nil
		})
		switch {
		case err == nil:
		case errors.Is(err, segment.ErrTorn) && id == newestLive && end == 0:
			if err = os.Remove(path); err != nil {
				return err
			}
			log.Printf("bitcask: removed %s: incomplete segment header", path)
			continue
		case errors.Is(err, segment.ErrTorn) && id == newestLive:
			dropped, err := truncate(path, end)
			if err != nil {
				return err
			}
			log.Printf("bitcask: truncated torn tail of %s: dropped %d bytes", path, dropped)
		case errors.Is(err, segment.ErrTorn):
			return fmt.Errorf("%w: %s at offset %d: %w", kv.ErrCorrupt, path, end, err)
		default:
			return err
		}
		kept = append(kept, id)
	}
	for k, s := range latest {
		if !s.deleted {
			db.keydir[k] = s.pos
			db.liveBytes += int64(s.pos.Len) - record.HeaderSize
		}
	}
	next := uint32(1)
	if len(ids) > 0 {
		next = ids[len(ids)-1] + 1
	}
	w, err := segment.Create(db.dir, next, segment.KindLive)
	if err != nil {
		return err
	}
	db.active = w
	if err = fsutil.SyncDir(db.dir); err != nil {
		w.Close()
		return err
	}
	for _, id := range append(kept, next) {
		r, err := openReader(segment.Name(db.dir, id))
		if err != nil {
			w.Close()
			return err
		}
		db.readers[id] = r
		st, err := r.f.Stat()
		if err != nil {
			w.Close()
			return err
		}
		db.diskBytes += st.Size()
	}
	return nil
}

func (db *DB) listSegments() ([]uint32, error) {
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return nil, err
	}
	var ids []uint32

	for _, e := range entries {
		name := e.Name()

		switch {
		case strings.HasSuffix(name, ".tmp"):
			if err := os.Remove(filepath.Join(db.dir, name)); err != nil {
				return nil, err
			}
		case strings.HasSuffix(name, ".seg"):
			id, err := strconv.ParseUint(strings.TrimSuffix(name, ".seg"), 10, 32)
			if err != nil {
				return nil, fmt.Errorf("bitcask: unexpected file %s: %w", name, err)
			}
			ids = append(ids, uint32(id))
		}
	}
	slices.Sort(ids)
	return ids, nil
}
func (db *DB) newestLive(ids []uint32) (uint32, error) {
	for _, id := range slices.Backward(ids) {
		kind, err := readKind(segment.Name(db.dir, id))
		if err != nil {
			return 0, err
		}
		if kind == segment.KindLive {
			return id, nil
		}
	}
	return 0, nil
}
func readKind(path string) (byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var hdr [segment.HeaderSize]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return segment.KindLive, nil
		}
		return 0, err
	}
	return hdr[5], nil
}
func truncate(path string, size int64) (int64, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if err = f.Truncate(size); err != nil {
		return 0, err
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	return st.Size() - size, nil
}

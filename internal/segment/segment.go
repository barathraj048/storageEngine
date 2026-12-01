// Package segment reads and writes the append-only files kvgo stores records in.
package segment

import (
	"fmt"
	"os"
	"path/filepath"
)

// HeaderSize is magic(4) + version(1) + kind(1) + reserved(2).
const HeaderSize = 8

const version = 1

var magic = [4]byte{'K', 'V', 'G', 'O'}

// Segment kinds, stored in the header.
const (
	KindLive      byte = 0 // appended record by record, may have a torn tail
	KindCompacted byte = 1 // written whole, then renamed into place
)

// Name returns the path of segment id inside dir.
func Name(dir string, id uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%08d.seg", id))
}

// Writer appends to one segment. It is not safe for concurrent use.
type Writer struct {
	f    *os.File
	id   uint32
	size int64
	err  error // sticky: after a failed write or sync, every call fails
}

// Create makes a new segment file and writes its header. It fails if the
// file already exists. The caller must fsync the directory afterwards.
func Create(dir string, id uint32, kind byte) (*Writer, error) {
	f, err := os.OpenFile(Name(dir, id), os.O_WRONLY|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	hdr := [HeaderSize]byte{magic[0], magic[1], magic[2], magic[3], version, kind, 0, 0}
	_, err = f.Write(hdr[:])
	if err != nil {
		f.Close()
		return nil, err
	}

	return &Writer{f: f, id: id, size: HeaderSize}, nil
}

// Append writes buf in one call and returns the offset it starts at.
func (w *Writer) Append(buf []byte) (int64, error) {
	if w.err != nil {
		return 0, w.err
	}
	_, err := w.f.Write(buf)
	if err != nil {
		// Part of buf may be on disk now. Appending after it would bury
		// garbage in the middle of the file, so refuse all further writes.
		w.err = fmt.Errorf("segment %d: append failed, writer is closed: %w", w.id, err)
		return 0, w.err
	}
	off := w.size
	w.size += int64(len(buf))
	return off, nil
}

// Sync forces everything appended so far onto the disk.
func (w *Writer) Sync() error {
	if w.err != nil {
		return w.err
	}
	err := w.f.Sync()
	if err != nil {
		// Never retry a failed fsync: the kernel may already have dropped
		// the data, so a second fsync can "succeed" with data lost.
		w.err = fmt.Errorf("segment %d: fsync failed, writer is closed: %w", w.id, err)
		return w.err
	}
	return nil
}

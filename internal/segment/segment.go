// Package segment reads and writes the append-only files kvgo stores records in.
package segment

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/barathraj048/kvgo/internal/record"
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

func TempName(dir string, id uint32) string {
	return Name(dir, id) + ".tmp"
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
func create(path string, id uint32, kind byte) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|os.O_APPEND, 0o644)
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

func Create(dir string, id uint32, kind byte) (*Writer, error) {
	return create(Name(dir, id), id, kind)
}

func CreateTemp(dir string, id uint32, kind byte) (*Writer, error) {
	return create(TempName(dir, id), id, kind)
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

// Id is segment-id, number in the file name.
func (w *Writer) ID() uint32 {
	return w.id
}

// Size is the number of bytes written so far, header included.
func (w *Writer) Size() int64 { return w.size }

// Close syncs the segment and closes the file. The file is closed even if
// the sync fails, and the sync error is the one reported.
func (w *Writer) Close() error {
	syncErr := w.Sync()
	closeErr := w.f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// ErrTorn means a segment stops partway through a record (or its header):
// the tail of the file was being written when the process stopped.
var ErrTorn = errors.New("segment: torn record")

// Scan reads the segment at path from the start and calls fn for each
// record, with the offset the record starts at. It stops at the first record
// that is incomplete or fails its checksum and returns that record's offset
// with ErrTorn; everything before goodEnd is intact. A clean file returns
// (end of file, nil). An error from fn stops the scan and is returned as is.
//
// Scan cannot tell a torn tail from damage in the middle of the file: the
// caller decides what a stop means from which segment it was scanning.
func Scan(path string, fn func(off int64, r record.Record) error) (goodEnd int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 1<<20)

	var hdr [HeaderSize]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return 0, ErrTorn // crashed while the segment was being created
	}
	if [4]byte(hdr[:4]) != magic || hdr[4] != version {
		return 0, fmt.Errorf("segment %s: not a kvgo segment (bad magic or version)", path)
	}

	off := int64(HeaderSize)
	var buf []byte
	for {
		peek, err := br.Peek(record.HeaderSize)
		if len(peek) == 0 && err == io.EOF {
			return off, nil // ended exactly on a record boundary
		}
		if err != nil {
			return off, ErrTorn // part of a record header
		}
		n, err := record.PeekLen(peek)
		if err != nil {
			return off, ErrTorn // impossible lengths or kind
		}
		if cap(buf) < n {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(br, buf); err != nil {
			return off, ErrTorn // body cut short
		}
		r, _, err := record.Decode(buf)
		if err != nil {
			return off, ErrTorn // checksum mismatch
		}
		if err := fn(off, r); err != nil {
			return off, err
		}
		off += int64(n)
	}
}

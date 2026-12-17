package bitcask

import (
	"os"
	"sync/atomic"
)

type SegReader struct {
	Path string
	F    *os.File
	ref  atomic.Int32
}

func openReader(path string) (*SegReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	t := &SegReader{
		Path: path,
		F:    f,
	}
	t.ref.Store(1)
	return t, nil
}

func (s *SegReader) acquire() {
	s.ref.Add(1)
}

func (s *SegReader) release() {
	if s.ref.Add(-1) == 0 {
		s.F.Close()
	}
}

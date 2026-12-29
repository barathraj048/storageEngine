package bitcask

import (
	"os"
	"sync/atomic"
)

type segReader struct {
	path string
	f    *os.File
	refs atomic.Int32

	size int64
	live int64
}

func openReader(path string) (*segReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	t := &segReader{
		path: path,
		f:    f,
	}
	t.refs.Store(1)
	return t, nil
}

func (s *segReader) acquire() {
	s.refs.Add(1)
}

func (s *segReader) release() {
	if s.refs.Add(-1) == 0 {
		s.f.Close()
	}
}

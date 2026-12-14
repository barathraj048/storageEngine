package memdb

import (
	"testing"

	kv "github.com/barathraj048/kvgo"
	"github.com/barathraj048/kvgo/internal/kvtest"
)

func TestConformance(t *testing.T) {
	var store Store
	kvtest.Run(t, func(t *testing.T, dir string) kv.DB { return store.Open(dir) })
}

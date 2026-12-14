package segment

import (
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// countSyncer counts Sync calls. The loop calls Sync while holding the
// mutex, so the test reads n under the same mutex.
type countSyncer struct {
	n   int
	err error // returned by every Sync, if set
}

func (c *countSyncer) Sync() error {
	c.n++
	return c.err
}

func TestBatchSyncsOnSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		c := &countSyncer{}
		l := Start(&mu, c, 10*time.Millisecond)
		time.Sleep(55 * time.Millisecond) // fake clock: returns instantly
		synctest.Wait()                   // let the loop goroutine catch up
		mu.Lock()
		got := c.n
		mu.Unlock()
		if got != 5 {
			t.Fatalf("after 55ms: %d syncs, want 5", got)
		}
		if err := l.Stop(); err != nil {
			t.Fatalf("Stop: %v", err)
		}
	})
}

func TestBatchStopsAfterFailedSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		boom := errors.New("disk gone")
		c := &countSyncer{err: boom}
		l := Start(&mu, c, 10*time.Millisecond)
		time.Sleep(55 * time.Millisecond) // five ticks pass, but the loop quit after the first
		synctest.Wait()
		mu.Lock()
		got := c.n
		mu.Unlock()
		if got != 1 {
			t.Fatalf("%d syncs after a failure, want 1 (never retry a failed fsync)", got)
		}
		if err := l.Stop(); !errors.Is(err, boom) {
			t.Fatalf("Stop() = %v, want %v", err, boom)
		}
	})
}

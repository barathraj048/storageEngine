package segment

import (
	"sync"
	"time"
)

type Syncer interface {
	Sync() error
}

type Loop struct {
	done chan struct{} //if the channel has struct {} type then it used as a lever
	wg   sync.WaitGroup
	err  error
}

func Start(mu *sync.Mutex, s Syncer, interval time.Duration) *Loop {
	l := &Loop{done: make(chan struct{})}
	l.wg.Add(1)

	go func() {
		defer l.wg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				mu.Lock()
				err := s.Sync()
				mu.Unlock()
				if err != nil {
					l.err = err
					return
				}
			case <-l.done:
				return
			}
		}
	}()
	return l
}

func (l *Loop) Stop() error {
	close(l.done)
	l.wg.Wait()
	return l.err
}

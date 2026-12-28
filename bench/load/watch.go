package main

import (
	"os"
	"sync"
	"syscall"
	"time"
)

// diskWatch writes and syncs 4 KiB two times per second, next to the cluster.
// So a run can tell a system that does not answer from a disk that does not
// answer: some virtual disks stop for seconds or minutes.
type diskWatch struct {
	mu    sync.Mutex
	worst time.Duration
	begin time.Time // of the write that runs now, or zero
	err   error
	end   chan struct{}
	done  chan struct{}
}

func watchDisk(path string) (*diskWatch, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := &diskWatch{end: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(w.done)
		defer f.Close()
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		w.watch(tick.C, func() error {
			if _, err := f.WriteAt(make([]byte, blockSize), 0); err != nil {
				return err
			}
			return syscall.Fdatasync(int(f.Fd()))
		})
	}()
	return w, nil
}

func (w *diskWatch) watch(tick <-chan time.Time, write func() error) {
	for {
		select {
		case <-w.end:
			return
		case <-tick:
		}
		w.mu.Lock()
		w.begin = time.Now()
		w.mu.Unlock()
		err := write()
		w.mu.Lock()
		w.worst, w.begin = max(w.worst, time.Since(w.begin)), time.Time{}
		if err != nil {
			w.err = err
		}
		w.mu.Unlock()
	}
}

// take returns the longest write since the last call, also if it still runs.
func (w *diskWatch) take() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := w.worst
	if !w.begin.IsZero() {
		out = max(out, time.Since(w.begin))
	}
	w.worst = 0
	return out
}

func (w *diskWatch) stop() error {
	close(w.end)
	<-w.done
	return w.err
}

// Package disk is the small part of a file system that the store needs, for
// one directory. OS is the real one. Sim keeps files in memory and can lose
// power, fail a sync, or run full, so that tests can do this at every step.
package disk

import (
	"errors"
	"io"
	"time"
)

// ErrLocked says that another process uses the directory.
var ErrLocked = errors.New("disk: another process uses the data directory")

// FS is one directory. Names have no path.
type FS interface {
	// Create makes an empty file, or empties the file that exists.
	Create(name string) (File, error)
	// OpenWrite opens a file that exists for writes at an offset.
	OpenWrite(name string) (File, error)
	// Open opens a file for reading. It stays readable after a Remove.
	Open(name string) (Reader, error)
	// ReadDisk returns the complete file as it is on the disk. The page cache
	// is not enough: after a failed sync it can hold data that the disk does
	// not have.
	ReadDisk(name string) ([]byte, error)
	Rename(from, to string) error
	Remove(name string) error
	// List returns all names, sorted.
	List() ([]string, error)
	// SyncDir makes all creates, renames and removes durable.
	SyncDir() error
}

// Reader is a file that is open for reading. ReadAt can be used by several
// goroutines at once.
type Reader interface {
	io.Reader
	io.ReaderAt
	io.Closer
	Size() int64
}

// File is a file that is open for writing.
type File interface {
	io.WriterAt
	// Sync makes the content and the size durable. After an error nothing is
	// known about the writes since the last good Sync, and a later Sync that
	// succeeds does not change that.
	Sync() error
	Close() error
}

// RemoveBeside returns fs with a Remove that does not wait for the disk: run
// gets the work. The delete of a file of 16 MiB takes about 1 ms on ext4. Its
// error is lost, so this is only for files that the next start would delete.
func RemoveBeside(fs FS, run func(func())) FS { return removeBeside{fs, run} }

type removeBeside struct {
	FS
	run func(func())
}

func (r removeBeside) Remove(name string) error {
	r.run(func() { _ = r.FS.Remove(name) })
	return nil
}

// StepSize limits what one sync of a large file has to write. The disk gives
// its answers in order, so a sync of the log waits for the one before it. At
// 200 MB/s this step takes 2.5 ms, and 16 MiB at once would take 80 ms.
const StepSize = 512 << 10

// InSteps returns a new file that syncs itself after each StepSize bytes. The
// last Sync stays with the caller. After each step the file rests: 1 means as
// long as its sync took. So the disk has time for the log, and several members
// on one disk do not fill its queue.
func InSteps(f File, rest float64) File { return &stepFile{File: f, rest: rest} }

type stepFile struct {
	File
	rest    float64
	waiting int // bytes without a sync
}

func (s *stepFile) WriteAt(p []byte, off int64) (n int, err error) {
	for len(p) > n && err == nil {
		k := min(len(p)-n, StepSize-s.waiting)
		k, err = s.File.WriteAt(p[n:n+k], off+int64(n))
		n += k
		s.waiting += k
		if s.waiting == StepSize && err == nil {
			s.waiting = 0
			start := time.Now()
			err = s.Sync()
			time.Sleep(time.Duration(s.rest * float64(time.Since(start))))
		}
	}
	return n, err
}

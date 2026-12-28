// Package disk is the small part of a file system that the store needs, for
// one directory. OS is the real one. Sim keeps files in memory and can lose
// power, fail a sync, or run full, so that tests can do this at every step.
package disk

import (
	"errors"
	"io"
)

// ErrLocked says that another process uses the directory.
var ErrLocked = errors.New("disk: another process uses the data directory")

// FS is one directory. Names have no path.
type FS interface {
	// Create makes an empty file, or empties the file that exists.
	Create(name string) (File, error)
	// OpenWrite opens a file that exists for writes at an offset.
	OpenWrite(name string) (File, error)
	// Open reads a file from its start.
	Open(name string) (io.ReadCloser, error)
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

// File is a file that is open for writing.
type File interface {
	io.WriterAt
	// Sync makes the content and the size durable. After an error nothing is
	// known about the writes since the last good Sync, and a later Sync that
	// succeeds does not change that.
	Sync() error
	Close() error
}

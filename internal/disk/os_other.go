//go:build !linux

package disk

import (
	"io"
	"os"
	"time"
)

const pageSize = 4096

func syncData(f *os.File) error { return f.Sync() }

func readDisk(path string) ([]byte, error) { return os.ReadFile(path) }

// Lock does nothing here: keel runs on Linux, and this file is only for
// development on other systems.
func Lock(string, time.Duration) (io.Closer, error) { return io.NopCloser(nil), nil }

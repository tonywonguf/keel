package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

const (
	blockSize = 4096
	groupSize = 128 << 10 // about 256 writes of 300 bytes in one sync
)

// The ways to write a log that probe compares.
const (
	appendFsync   = "append + fsync"
	fallocSync    = "fallocate, overwrite + fdatasync"
	zeroSync      = "zero-filled, overwrite + fdatasync"
	zeroDirect    = "zero-filled, O_DIRECT + fdatasync"
	zeroDirectFUA = "zero-filled, O_DIRECT + O_DSYNC"
)

// probe prints how long one write with its sync takes in dir, for several ways
// to write, two sizes, and one file or three files at once.
func probe(w io.Writer, dir string, n int) error {
	type kind struct {
		mode string
		size int
	}
	kinds := []kind{
		{appendFsync, blockSize}, {fallocSync, blockSize}, {zeroSync, blockSize},
		{zeroDirect, blockSize}, {zeroDirectFUA, blockSize},
		{appendFsync, groupSize}, {zeroSync, groupSize},
	}
	for _, files := range []int{1, 3} {
		for _, k := range kinds {
			var (
				wg   sync.WaitGroup
				mu   sync.Mutex
				all  []time.Duration
				errs error
			)
			for i := range files {
				wg.Go(func() {
					d, err := probeFile(filepath.Join(dir, fmt.Sprintf("probe-%d", i)), k.mode, k.size, n)
					mu.Lock()
					defer mu.Unlock()
					all, errs = append(all, d...), errors.Join(errs, err)
				})
			}
			wg.Wait()
			if errs != nil {
				return fmt.Errorf("%s: %w", k.mode, errs)
			}
			slices.Sort(all)
			us := time.Microsecond
			fmt.Fprintf(w, "files=%d  %3d KiB  %-36s p50=%-8v p90=%-8v p99=%-8v max=%v\n", files, k.size>>10, k.mode,
				percentile(all, 50).Round(us), percentile(all, 90).Round(us), percentile(all, 99).Round(us), percentile(all, 100).Round(us))
		}
	}
	return nil
}

func probeFile(path, mode string, size, n int) ([]time.Duration, error) {
	flags := os.O_RDWR
	switch mode {
	case zeroDirect:
		flags |= syscall.O_DIRECT
	case zeroDirectFUA:
		flags |= syscall.O_DIRECT | syscall.O_DSYNC
	}
	defer os.Remove(path)
	if err := prepare(path, mode, int64(n)*int64(size)); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, flags, 0o600)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := aligned(size)
	out := make([]time.Duration, 0, n)
	for i := range n {
		t := time.Now()
		if _, err := f.WriteAt(buf, int64(i)*int64(size)); err != nil {
			return nil, err
		}
		switch mode {
		case appendFsync:
			err = f.Sync()
		case zeroDirectFUA: // the write itself is durable
		default:
			err = syscall.Fdatasync(int(f.Fd()))
		}
		if err != nil {
			return nil, err
		}
		out = append(out, time.Since(t))
	}
	return out, nil
}

// prepare creates the file in the state that the mode needs, and syncs it.
func prepare(path, mode string, size int64) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	switch mode {
	case appendFsync:
	case fallocSync:
		err = syscall.Fallocate(int(f.Fd()), 0, 0, size)
	default:
		_, err = io.CopyN(f, zeros{}, size)
	}
	return errors.Join(err, f.Sync(), f.Close())
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) { clear(p); return len(p), nil }

// aligned returns size bytes with no zeros, at an address that O_DIRECT accepts.
func aligned(size int) []byte {
	raw := make([]byte, size+blockSize)
	off := (blockSize - int(uintptr(unsafe.Pointer(&raw[0]))%blockSize)) % blockSize
	b := raw[off : off+size]
	for i := range b {
		b[i] = byte(i) | 1
	}
	return b
}

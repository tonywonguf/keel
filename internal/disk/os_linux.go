package disk

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"time"
	"unsafe"
)

const pageSize = 4096

// syncData uses fdatasync. It makes the data durable and all metadata that is
// necessary to read it back, so also a new file size and new blocks. It leaves
// out the time stamps. When a file has its final size and its blocks were
// written before, there is no such metadata, and the file system does not have
// to commit its journal.
func syncData(f *os.File) error {
	for {
		err := syscall.Fdatasync(int(f.Fd()))
		if !errors.Is(err, syscall.EINTR) {
			return os.NewSyscallError("fdatasync", err)
		}
	}
}

// readDisk reads with O_DIRECT, which goes around the page cache. Some file
// systems do not have it. There it is a normal read.
func readDisk(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_DIRECT, 0)
	if errors.Is(err, syscall.EINVAL) {
		return os.ReadFile(path)
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := int(st.Size())
	buf := aligned(size/pageSize*pageSize + pageSize)
	n := 0
	for n < size {
		k, err := f.ReadAt(buf[n:], int64(n))
		n += k
		if errors.Is(err, syscall.EINVAL) {
			return os.ReadFile(path)
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if k == 0 {
			break
		}
	}
	return buf[:n], nil
}

// aligned returns n bytes at an address that O_DIRECT accepts.
func aligned(n int) []byte {
	raw := make([]byte, n+pageSize)
	off := (pageSize - int(uintptr(unsafe.Pointer(&raw[0]))%pageSize)) % pageSize
	return raw[off : off+n]
}

// Lock makes this process the only one that uses dir. The kernel gives the
// lock back when the process ends, also after a kill. While another process
// has it, Lock tries again until wait is over and then returns ErrLocked.
func Lock(dir string, wait time.Duration) (io.Closer, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	for end := time.Now().Add(wait); ; time.Sleep(5 * time.Millisecond) {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return f, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			err = os.NewSyscallError("flock", err)
		} else if time.Now().Before(end) {
			continue
		} else {
			err = ErrLocked
		}
		return nil, errors.Join(err, f.Close())
	}
}

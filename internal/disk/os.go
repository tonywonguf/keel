package disk

import (
	"errors"
	"os"
	"path/filepath"
)

type osFS struct{ dir string }

// OS returns the directory dir on the real file system. It creates the
// directory if it does not exist.
func OS(dir string) (FS, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	// The directory itself must survive a power loss too.
	if err := syncDir(filepath.Dir(filepath.Clean(dir))); err != nil {
		return nil, err
	}
	return osFS{dir}, nil
}

func (o osFS) path(name string) string { return filepath.Join(o.dir, name) }

func (o osFS) Create(name string) (File, error) {
	return openFile(o.path(name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY)
}

func (o osFS) OpenWrite(name string) (File, error) { return openFile(o.path(name), os.O_WRONLY) }

func openFile(path string, flag int) (File, error) {
	f, err := os.OpenFile(path, flag, 0o644)
	if err != nil {
		return nil, err
	}
	return osFile{f}, nil
}

func (o osFS) Open(name string) (Reader, error) {
	f, err := os.Open(o.path(name))
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return osReader{f, st.Size()}, nil
}

type osReader struct {
	*os.File
	size int64
}

func (r osReader) Size() int64 { return r.size }

func (o osFS) Rename(from, to string) error { return os.Rename(o.path(from), o.path(to)) }

func (o osFS) Remove(name string) error { return os.Remove(o.path(name)) }

func (o osFS) List() ([]string, error) {
	ents, err := os.ReadDir(o.dir) // sorted
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range ents {
		if e.Type().IsRegular() {
			names = append(names, e.Name())
		}
	}
	return names, nil
}

func (o osFS) SyncDir() error { return syncDir(o.dir) }

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func (o osFS) ReadDisk(name string) ([]byte, error) { return readDisk(o.path(name)) }

type osFile struct{ f *os.File }

func (o osFile) WriteAt(p []byte, off int64) (int, error) { return o.f.WriteAt(p, off) }

func (o osFile) Sync() error { return syncData(o.f) }

func (o osFile) Close() error { return o.f.Close() }

//go:build !linux

package disk

import "os"

const pageSize = 4096

func syncData(f *os.File) error { return f.Sync() }

func readDisk(path string) ([]byte, error) { return os.ReadFile(path) }

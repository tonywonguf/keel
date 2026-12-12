package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strings"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// A snapshot file is [4 bytes CRC32C][protobuf raftpb.Snapshot]. The name is
// snap-<index as 20 digits>.snap, so a name sort is an index sort.

const (
	snapPrefix = "snap-"
	snapSuffix = ".snap"
	snapKeep   = 2
)

func snapName(index uint64) string {
	return fmt.Sprintf("%s%020d%s", snapPrefix, index, snapSuffix)
}

// saveSnapshotFile writes snap durably (temp file, fsync, rename, fsync dir)
// and removes older snapshot files beyond the newest snapKeep.
func saveSnapshotFile(dir string, snap *pb.Snapshot) error {
	data, err := proto.Marshal(snap)
	if err != nil {
		return err
	}
	buf := make([]byte, 4, 4+len(data))
	binary.LittleEndian.PutUint32(buf, crc32.Checksum(data, crcTable))
	buf = append(buf, data...)

	final := filepath.Join(dir, snapName(snap.GetMetadata().GetIndex()))
	tmp := final + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		return err
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	names, err := snapNames(dir)
	if err != nil {
		return err
	}
	for i := 0; i < len(names)-snapKeep; i++ {
		_ = os.Remove(filepath.Join(dir, names[i]))
	}
	return nil
}

// snapNames lists snapshot files, oldest first.
func snapNames(dir string) ([]string, error) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, de := range des {
		n := de.Name()
		if strings.HasPrefix(n, snapPrefix) && strings.HasSuffix(n, snapSuffix) {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	return names, nil
}

func readSnapshotFile(path string) (*pb.Snapshot, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(b) < 4 {
		return nil, fmt.Errorf("%w: snapshot %s too short", ErrCorrupt, filepath.Base(path))
	}
	if crc32.Checksum(b[4:], crcTable) != binary.LittleEndian.Uint32(b[:4]) {
		return nil, fmt.Errorf("%w: snapshot %s", ErrCRCMismatch, filepath.Base(path))
	}
	snap := &pb.Snapshot{}
	if err := proto.Unmarshal(b[4:], snap); err != nil {
		return nil, fmt.Errorf("%w: snapshot %s: %v", ErrCorrupt, filepath.Base(path), err)
	}
	return snap, nil
}

// loadNewestSnapshot returns the newest snapshot that passes its checksum, or
// nil if there is none. A damaged newer file falls back to an older one.
func loadNewestSnapshot(dir string) (*pb.Snapshot, error) {
	names, err := snapNames(dir)
	if err != nil {
		return nil, err
	}
	var lastErr error
	for i := len(names) - 1; i >= 0; i-- {
		snap, err := readSnapshotFile(filepath.Join(dir, names[i]))
		if err == nil {
			return snap, nil
		}
		if !errors.Is(err, ErrCRCMismatch) && !errors.Is(err, ErrCorrupt) {
			return nil, err
		}
		lastErr = err
	}
	if lastErr != nil && len(names) > 0 {
		return nil, lastErr
	}
	return nil, nil
}

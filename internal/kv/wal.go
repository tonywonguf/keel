package kv

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// The write-ahead log is one append-only file. Each record is:
//
//	[4 bytes length L][4 bytes CRC32C of the next L bytes][1 byte type][L-1 bytes payload]
//
// The payload is a protobuf HardState or Entry. On open, a record that is cut
// short at the end of the file (a torn write after a crash) is dropped and the
// file is truncated to the last whole record. A whole record with a bad CRC is
// corruption and opening fails with ErrCRCMismatch.

const (
	walFileName = "wal.log"

	recHardState byte = 1
	recEntry     byte = 2

	recHeaderSize = 8
	maxRecordSize = 64 << 20
)

var (
	// ErrCRCMismatch means a whole WAL or snapshot record failed its checksum.
	ErrCRCMismatch = errors.New("kv: crc mismatch")
	// ErrCorrupt means the WAL content is not a valid raft log.
	ErrCorrupt = errors.New("kv: corrupt wal")

	crcTable = crc32.MakeTable(crc32.Castagnoli)

	syncFile  = func(f *os.File) error { return f.Sync() }
	syncDirFn = syncDir
)

// WAL is the durable raft log of one node.
type WAL struct {
	dir string
	f   *os.File
	w   *bufio.Writer
	// failed is set when Rewrite renamed the new file into place but could not
	// sync the directory. It is then unknown which file a crash would keep, so
	// no later write may report success. Reopen the WAL to continue.
	failed error
}

func (w *WAL) usable() error {
	if w.failed != nil {
		return fmt.Errorf("kv: wal unusable after failed rewrite: %w", w.failed)
	}
	return nil
}

// WALState is what OpenWAL recovers from disk.
type WALState struct {
	HardState *pb.HardState
	Snapshot  *pb.Snapshot // nil if there is no snapshot
	Entries   []*pb.Entry  // entries after the snapshot index, contiguous
}

// Empty reports whether nothing was recovered (a fresh data directory).
func (s *WALState) Empty() bool {
	return s.Snapshot == nil && len(s.Entries) == 0 && (s.HardState == nil || s.HardState.GetTerm() == 0)
}

type walRecord struct {
	typ  byte
	data []byte
}

// readRecords reads records until the end of r. It returns the records, the
// byte offset after the last whole record, and an error for corruption.
// A short final record is not an error: it is a torn write.
func readRecords(r io.Reader) ([]walRecord, int64, error) {
	br := bufio.NewReader(r)
	var (
		recs   []walRecord
		offset int64
		hdr    [recHeaderSize]byte
	)
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return recs, offset, nil
			}
			return recs, offset, err
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		if n == 0 || n > maxRecordSize {
			// A zero or absurd length cannot come from a whole record. If it is
			// the tail of the file it is a torn header; otherwise corruption.
			if _, err := br.Peek(1); err != nil {
				return recs, offset, nil
			}
			return recs, offset, fmt.Errorf("%w: bad record length %d at offset %d", ErrCorrupt, n, offset)
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(br, body); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return recs, offset, nil
			}
			return recs, offset, err
		}
		if crc32.Checksum(body, crcTable) != sum {
			return recs, offset, fmt.Errorf("%w: wal record at offset %d", ErrCRCMismatch, offset)
		}
		recs = append(recs, walRecord{typ: body[0], data: body[1:]})
		offset += recHeaderSize + int64(n)
	}
}

func encodeRecord(buf []byte, typ byte, m proto.Message) ([]byte, error) {
	data, err := proto.Marshal(m)
	if err != nil {
		return nil, err
	}
	body := make([]byte, 0, 1+len(data))
	body = append(body, typ)
	body = append(body, data...)
	var hdr [recHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(body)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(body, crcTable))
	buf = append(buf, hdr[:]...)
	return append(buf, body...), nil
}

// OpenWAL opens (or creates) the WAL and the newest valid snapshot in dir and
// returns the recovered state.
func OpenWAL(dir string) (*WAL, *WALState, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, nil, err
	}
	snap, err := loadNewestSnapshot(dir)
	if err != nil {
		return nil, nil, err
	}
	path := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o640)
	if err != nil {
		return nil, nil, err
	}
	recs, valid, err := readRecords(f)
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	st, err := replay(recs, snap)
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	// Drop a torn tail so new records follow the last whole record.
	if err := f.Truncate(valid); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if _, err := f.Seek(valid, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	return &WAL{dir: dir, f: f, w: bufio.NewWriterSize(f, 64<<10)}, st, nil
}

// replay rebuilds the log from WAL records on top of an optional snapshot.
func replay(recs []walRecord, snap *pb.Snapshot) (*WALState, error) {
	st := &WALState{HardState: &pb.HardState{}, Snapshot: snap}
	var snapIndex, snapTerm uint64
	if snap != nil {
		snapIndex = snap.GetMetadata().GetIndex()
		snapTerm = snap.GetMetadata().GetTerm()
	}
	var ents []*pb.Entry
	for _, r := range recs {
		switch r.typ {
		case recHardState:
			hs := &pb.HardState{}
			if err := proto.Unmarshal(r.data, hs); err != nil {
				return nil, fmt.Errorf("%w: hardstate: %v", ErrCorrupt, err)
			}
			st.HardState = hs
		case recEntry:
			e := &pb.Entry{}
			if err := proto.Unmarshal(r.data, e); err != nil {
				return nil, fmt.Errorf("%w: entry: %v", ErrCorrupt, err)
			}
			idx := e.GetIndex()
			if len(ents) > 0 {
				first := ents[0].GetIndex()
				last := ents[len(ents)-1].GetIndex()
				switch {
				case idx > last+1:
					return nil, fmt.Errorf("%w: gap in log: index %d after %d", ErrCorrupt, idx, last)
				case idx <= first:
					ents = ents[:0]
				default:
					// A later record at index idx replaces idx and everything after it.
					ents = ents[:idx-first]
				}
			}
			ents = append(ents, e)
		default:
			return nil, fmt.Errorf("%w: unknown record type %d", ErrCorrupt, r.typ)
		}
	}
	// Keep only entries after the snapshot. If the WAL holds the snapshot index
	// with another term, the WAL tail belongs to a log that the snapshot
	// replaced, so drop it.
	if snap != nil {
		var keep []*pb.Entry
		if n := len(ents); n > 0 {
			first, last := ents[0].GetIndex(), ents[n-1].GetIndex()
			switch {
			case last <= snapIndex:
				// The whole WAL is covered by the snapshot.
			case first == snapIndex+1:
				// Written by Rewrite right after this snapshot.
				keep = ents
			case first > snapIndex+1:
				return nil, fmt.Errorf("%w: log starts at %d but snapshot ends at %d", ErrCorrupt, first, snapIndex)
			default:
				if ents[snapIndex-first].GetTerm() == snapTerm {
					keep = ents[snapIndex-first+1:]
				}
			}
		}
		ents = keep
		// The snapshot is committed by definition.
		if st.HardState.GetCommit() < snapIndex {
			st.HardState.Commit = new(snapIndex)
		}
		if st.HardState.GetTerm() < snapTerm {
			st.HardState.Term = new(snapTerm)
		}
	}
	st.Entries = ents
	// Commit can never point past the recovered log.
	lastIndex := snapIndex
	if n := len(ents); n > 0 {
		lastIndex = ents[n-1].GetIndex()
	}
	if st.HardState.GetCommit() > lastIndex {
		st.HardState.Commit = new(lastIndex)
	}
	return st, nil
}

// Save appends a HardState (if not nil or empty) and entries. If sync is true,
// it calls fsync before it returns.
func (w *WAL) Save(hs *pb.HardState, ents []*pb.Entry, sync bool) error {
	if err := w.usable(); err != nil {
		return err
	}
	var buf []byte
	var err error
	if hs != nil && (hs.Term != nil || hs.Vote != nil || hs.Commit != nil) {
		if buf, err = encodeRecord(buf, recHardState, hs); err != nil {
			return err
		}
	}
	for _, e := range ents {
		if buf, err = encodeRecord(buf, recEntry, e); err != nil {
			return err
		}
	}
	if len(buf) == 0 {
		return nil
	}
	if _, err := w.w.Write(buf); err != nil {
		return err
	}
	if err := w.w.Flush(); err != nil {
		return err
	}
	if sync {
		return syncFile(w.f)
	}
	return nil
}

// Rewrite replaces the WAL with a new file that holds only hs and ents. It is
// used after a snapshot to drop the compacted prefix. The new file is written
// and synced under a temporary name and then renamed over the old one.
func (w *WAL) Rewrite(hs *pb.HardState, ents []*pb.Entry) error {
	if err := w.usable(); err != nil {
		return err
	}
	tmp := filepath.Join(w.dir, walFileName+".tmp")
	f, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		return err
	}
	nw := &WAL{dir: w.dir, f: f, w: bufio.NewWriterSize(f, 64<<10)}
	if err := nw.Save(hs, ents, true); err != nil {
		_ = f.Close()
		return err
	}
	if err := os.Rename(tmp, filepath.Join(w.dir, walFileName)); err != nil {
		_ = f.Close()
		return err
	}
	if err := syncDirFn(w.dir); err != nil {
		_ = f.Close()
		w.failed = err
		return err
	}
	_ = w.f.Close()
	w.f, w.w = nw.f, nw.w
	return nil
}

// Close flushes and closes the WAL file.
func (w *WAL) Close() error {
	if w.f == nil {
		return nil
	}
	ferr := w.w.Flush()
	serr := syncFile(w.f)
	cerr := w.f.Close()
	w.f = nil
	return errors.Join(ferr, serr, cerr)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return syncFile(d)
}

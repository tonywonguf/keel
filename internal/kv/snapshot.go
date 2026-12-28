package kv

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/tonywonguf/keel/internal/disk"
	"github.com/tonywonguf/keel/internal/wal"
)

// A snapshot file is a stream, so that nobody needs the complete file in
// memory:
//
//	magic, then blocks: length (4 bytes), CRC32C of the payload (4), payload
//
// The first byte of a payload is its type. The first block is the header, the
// last one is the end with the number of keys, and the blocks between them
// hold keys and values. A file without an end block is not complete.
//
// A file counts only when the log has a mark for it. So a crash while a file
// is written, renamed or received changes nothing.
const (
	snapMagic    = "KEELSNP1"
	snapBlock    = 256 << 10
	maxSnapBlock = 64 << 20 // one key with its value fits by far

	blockHeader byte = 'H'
	blockKeys   byte = 'K'
	blockEnd    byte = 'E'
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var errSnapshot = errors.New("kv: damaged snapshot")

// snapHeader is what a snapshot has besides the keys.
type snapHeader struct {
	Index   uint64            `json:"index"`
	Term    uint64            `json:"term"`
	Voters  []uint64          `json:"voters"`
	Learner []uint64          `json:"learners,omitempty"`
	Members map[uint64]string `json:"members"` // peer URLs
	// Removed lists the members that were removed, so that the others can tell
	// them that they are out.
	Removed []uint64 `json:"removed,omitempty"`
}

func (h snapHeader) mark(received bool) *wal.Mark {
	return &wal.Mark{Index: h.Index, Term: h.Term, Received: received}
}

// raftSnapshot returns the message form. It has no data: the data travels as a
// file.
func (h snapHeader) raftSnapshot() *pb.Snapshot {
	return &pb.Snapshot{Metadata: &pb.SnapshotMetadata{
		Index: new(h.Index), Term: new(h.Term),
		ConfState: &pb.ConfState{Voters: h.Voters, Learners: h.Learner},
	}}
}

// writeSnapshot writes keys in order, so equal states give equal files.
func writeSnapshot(w io.Writer, h snapHeader, data map[string]string) error {
	if _, err := io.WriteString(w, snapMagic); err != nil {
		return err
	}
	b, err := json.Marshal(h)
	if err != nil {
		return err
	}
	block := append(make([]byte, 8, snapBlock+4096), blockHeader)
	flush := func(next byte) error {
		binary.LittleEndian.PutUint32(block, uint32(len(block)-8))
		binary.LittleEndian.PutUint32(block[4:], crc32.Checksum(block[8:], crcTable))
		_, err := w.Write(block)
		block = append(block[:8], next)
		return err
	}
	block = append(block, b...)
	if err := flush(blockKeys); err != nil {
		return err
	}
	for _, k := range slices.Sorted(maps.Keys(data)) {
		block = appendString(appendString(block, k), data[k])
		if len(block) >= snapBlock {
			if err := flush(blockKeys); err != nil {
				return err
			}
		}
	}
	if err := flush(blockEnd); err != nil {
		return err
	}
	block = binary.AppendUvarint(block, uint64(len(data)))
	return flush(0)
}

func appendString(b []byte, s string) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

func cutString(b []byte) (string, []byte, bool) {
	n, k := binary.Uvarint(b)
	if k <= 0 || n > uint64(len(b)-k) {
		return "", nil, false
	}
	return string(b[k : k+int(n)]), b[k+int(n):], true
}

// readSnapshot reads and checks a complete snapshot. A nil data only checks.
func readSnapshot(r io.Reader, data map[string]string) (snapHeader, error) {
	var h snapHeader
	bad := func(why string) (snapHeader, error) { return h, fmt.Errorf("%w: %s", errSnapshot, why) }
	magic := make([]byte, len(snapMagic))
	if _, err := io.ReadFull(r, magic); err != nil || string(magic) != snapMagic {
		return bad("wrong start")
	}
	var (
		head  [8]byte
		block []byte
		keys  uint64
	)
	for i := 0; ; i++ {
		if _, err := io.ReadFull(r, head[:]); err != nil {
			return bad("it ends too early")
		}
		n := binary.LittleEndian.Uint32(head[:])
		if n < 1 || n > maxSnapBlock {
			return bad("wrong block length")
		}
		block = slices.Grow(block[:0], int(n))[:n]
		if _, err := io.ReadFull(r, block); err != nil {
			return bad("it ends too early")
		}
		if crc32.Checksum(block, crcTable) != binary.LittleEndian.Uint32(head[4:]) {
			return bad("wrong checksum")
		}
		typ, b := block[0], block[1:]
		switch {
		case (i == 0) != (typ == blockHeader):
			return bad("wrong order of blocks")
		case typ == blockHeader:
			if err := json.Unmarshal(b, &h); err != nil {
				return bad(err.Error())
			}
		case typ == blockKeys:
			for len(b) > 0 {
				k, rest, ok1 := cutString(b)
				v, rest, ok2 := cutString(rest)
				if !ok1 || !ok2 {
					return bad("wrong key length")
				}
				if data != nil {
					data[k] = v
				}
				keys++
				b = rest
			}
		case typ == blockEnd:
			if n, k := binary.Uvarint(b); k <= 0 || n != keys {
				return bad("wrong number of keys")
			}
			if _, err := io.ReadFull(r, head[:1]); err != io.EOF {
				return bad("there is data behind the end")
			}
			return h, nil
		default:
			return bad("unknown block")
		}
	}
}

// snapshots keeps the snapshot files of one member.
type snapshots struct {
	fs        disk.FS
	receiving sync.Mutex
}

const (
	snapPrefix = "snap-"
	snapSuffix = ".snap"
	tmpSuffix  = ".tmp"
)

func snapName(index, term uint64) string {
	return fmt.Sprintf("%s%016d-%016d%s", snapPrefix, index, term, snapSuffix)
}

// save makes a file durable. It returns its size.
func (s *snapshots) save(h snapHeader, data map[string]string) (int64, error) {
	return s.store(snapName(h.Index, h.Term), "own"+tmpSuffix, func(w io.Writer) error { return writeSnapshot(w, h, data) })
}

// receive stores a snapshot from the leader. It returns only when the file is
// complete, checked and durable. Two transfers at once are refused.
func (s *snapshots) receive(r io.Reader, index, term uint64) error {
	if !s.receiving.TryLock() {
		return errors.New("kv: another snapshot arrives already")
	}
	defer s.receiving.Unlock()
	_, err := s.store(snapName(index, term), "received"+tmpSuffix, func(w io.Writer) error {
		h, err := readSnapshot(io.TeeReader(r, w), nil)
		if err == nil && (h.Index != index || h.Term != term) {
			err = fmt.Errorf("%w: it is for index %d of term %d, not for index %d of term %d", errSnapshot, h.Index, h.Term, index, term)
		}
		return err
	})
	return err
}

func (s *snapshots) store(name, tmp string, write func(io.Writer) error) (int64, error) {
	f, err := s.fs.Create(tmp)
	if err != nil {
		return 0, err
	}
	w := &offsetWriter{f: f}
	buf := bufio.NewWriterSize(w, snapBlock)
	if err := errors.Join(write(buf), buf.Flush()); err != nil {
		return 0, errors.Join(err, f.Close(), s.fs.Remove(tmp))
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return 0, err
	}
	if err := s.fs.Rename(tmp, name); err != nil {
		return 0, err
	}
	return w.off, s.fs.SyncDir()
}

type offsetWriter struct {
	f   disk.File
	off int64
}

func (w *offsetWriter) Write(p []byte) (int, error) {
	n, err := w.f.WriteAt(p, w.off)
	w.off += int64(n)
	return n, err
}

// load reads the file that the mark m names.
func (s *snapshots) load(m wal.Mark) (snapHeader, map[string]string, error) {
	name := snapName(m.Index, m.Term)
	f, err := s.fs.Open(name)
	if err != nil {
		return snapHeader{}, nil, fmt.Errorf("%w: %s: %w", wal.ErrDamaged, name, err)
	}
	defer f.Close()
	data := map[string]string{}
	h, err := readSnapshot(bufio.NewReaderSize(f, snapBlock), data)
	if err == nil && (h.Index != m.Index || h.Term != m.Term) {
		err = errSnapshot
	}
	if err != nil {
		return snapHeader{}, nil, fmt.Errorf("%w: %s: %w", wal.ErrDamaged, name, err)
	}
	return h, data, nil
}

// clean removes the files that are older than the mark m. all also removes
// newer files and rests of a write; that is right only at the start, when
// nothing else runs.
func (s *snapshots) clean(m wal.Mark, all bool) error {
	names, err := s.fs.List()
	if err != nil {
		return err
	}
	keep := snapName(m.Index, m.Term)
	for _, name := range names {
		snap := strings.HasPrefix(name, snapPrefix) && strings.HasSuffix(name, snapSuffix)
		if snap && name < keep || all && (snap && name != keep || strings.HasSuffix(name, tmpSuffix)) {
			if err := s.fs.Remove(name); err != nil {
				return err
			}
		}
	}
	return nil
}

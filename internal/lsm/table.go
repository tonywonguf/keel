package lsm

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/tonywonguf/keel/internal/disk"
)

// A table file is written once and never changed:
//
//	blocks   entries in order, about 16 KiB, then the CRC32C of the block
//	tail     first key, offset and length of each block; last key; Bloom filter
//	footer   offset, length and CRC32C of the tail, magic (24 bytes)
//
// One entry is: length of the key, key, seq*2 + delete bit, length of the
// value, value. The tail stays in memory while the table is open.
const (
	blockSize  = 16 << 10
	writeSize  = 1 << 20
	syncSize   = 4 << 20 // a sync of much more would hold up the syncs of the log
	footerSize = 24
	tableMagic = 0x314c42544c45454b // "KEELTBL1", little endian
	bloomBits  = 10                 // for each key: 1% of the lookups of a missing key read a block
	bloomProbe = 7
)

// ErrDamaged means that a table cannot be read, or does not have the content
// that was written.
var ErrDamaged = errors.New("lsm: damaged table")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type blockRef struct {
	first string
	off   int64
	size  int // with the CRC
}

// table is an open table file.
type table struct {
	Table
	fs          disk.FS
	f           disk.Reader
	first, last string
	blocks      []blockRef
	bloom       []byte

	refs   atomic.Int32 // versions that have it
	remove atomic.Bool  // delete the file when nobody uses it
}

func tableName(num uint64) string { return fmt.Sprintf("%016d.tbl", num) }

type tableWriter struct {
	f      disk.File
	off    int64  // of the start of buf
	buf    []byte // complete blocks, then the present one
	start  int    // of the present block in buf
	blocks []blockRef
	last   string
	hashes []uint64
	synced int64
}

func (w *tableWriter) add(e *entry) error {
	if w.start == len(w.buf) {
		w.blocks = append(w.blocks, blockRef{first: e.key, off: w.off + int64(w.start)})
	}
	w.buf = appendString(w.buf, e.key)
	seq := e.seq << 1
	if e.del {
		seq |= 1
	}
	w.buf = binary.AppendUvarint(w.buf, seq)
	w.buf = appendString(w.buf, e.value)
	w.last = e.key
	w.hashes = append(w.hashes, hash(e.key))
	if len(w.buf)-w.start >= blockSize {
		w.endBlock()
	}
	if len(w.buf) >= writeSize {
		return w.flush()
	}
	return nil
}

func (w *tableWriter) endBlock() {
	if w.start == len(w.buf) {
		return
	}
	w.buf = binary.LittleEndian.AppendUint32(w.buf, crc32.Checksum(w.buf[w.start:], crcTable))
	w.blocks[len(w.blocks)-1].size = len(w.buf) - w.start
	w.start = len(w.buf)
}

// flush writes the complete blocks.
func (w *tableWriter) flush() error {
	if _, err := w.f.WriteAt(w.buf[:w.start], w.off); err != nil {
		return err
	}
	w.off += int64(w.start)
	w.buf = append(w.buf[:0], w.buf[w.start:]...)
	w.start = 0
	if w.off-w.synced < syncSize {
		return nil
	}
	w.synced = w.off
	return w.f.Sync()
}

func (w *tableWriter) size() int64 { return w.off + int64(len(w.buf)) }

// finish makes the file durable. Its name is durable after a SyncDir.
func (w *tableWriter) finish() error {
	w.endBlock()
	tail := binary.AppendUvarint(nil, uint64(len(w.blocks)))
	for _, b := range w.blocks {
		tail = appendString(tail, b.first)
		tail = binary.AppendUvarint(tail, uint64(b.off))
		tail = binary.AppendUvarint(tail, uint64(b.size))
	}
	tail = appendString(tail, w.last)
	tail = appendString(tail, newBloom(w.hashes))
	at := w.off + int64(len(w.buf))
	w.buf = append(w.buf, tail...)
	w.buf = binary.LittleEndian.AppendUint64(w.buf, uint64(at))
	w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(tail)))
	w.buf = binary.LittleEndian.AppendUint32(w.buf, crc32.Checksum(tail, crcTable))
	w.buf = binary.LittleEndian.AppendUint64(w.buf, tableMagic)
	w.start = len(w.buf)
	return errors.Join(w.flush(), w.f.Sync(), w.f.Close())
}

func openTable(fs disk.FS, t Table) (*table, error) {
	out := &table{Table: t, fs: fs}
	bad := func(why string) (*table, error) { return nil, out.damaged(why) }
	f, err := fs.Open(tableName(t.Num))
	if err != nil {
		return nil, out.unreadable(err)
	}
	out.f = f
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
		}
	}()
	if f.Size() != t.Size || t.Size < footerSize {
		return bad("wrong size")
	}
	footer := make([]byte, footerSize)
	if _, err := f.ReadAt(footer, t.Size-footerSize); err != nil {
		return nil, out.unreadable(err)
	}
	le := binary.LittleEndian
	at, n := le.Uint64(footer), int64(le.Uint32(footer[8:]))
	if le.Uint64(footer[16:]) != tableMagic || int64(at) != t.Size-footerSize-n || n > t.Size {
		return bad("wrong footer")
	}
	tail := make([]byte, n)
	if _, err := f.ReadAt(tail, int64(at)); err != nil {
		return nil, out.unreadable(err)
	}
	if crc32.Checksum(tail, crcTable) != le.Uint32(footer[12:]) {
		return bad("wrong checksum of the tail")
	}
	r := reader{b: tail}
	for range r.uvarint() {
		b := blockRef{first: string(r.bytes()), off: int64(r.uvarint()), size: int(r.uvarint())}
		if r.bad {
			break
		}
		out.blocks = append(out.blocks, b)
	}
	out.last, out.bloom = string(r.bytes()), r.bytes()
	if r.bad || len(out.blocks) == 0 {
		return bad("wrong tail")
	}
	out.first = out.blocks[0].first
	ok = true
	return out, nil
}

func (t *table) damaged(why string) error {
	return fmt.Errorf("%w: %s: %s", ErrDamaged, tableName(t.Num), why)
}

// unreadable keeps the cause, for example an I/O error of the disk.
func (t *table) unreadable(err error) error {
	return fmt.Errorf("%w: %s: %w", ErrDamaged, tableName(t.Num), err)
}

// release ends one use. The last one closes the file, and deletes it if the
// manifest does not name it any more.
func (t *table) release() {
	if t.refs.Add(-1) > 0 {
		return
	}
	_ = t.f.Close()
	if t.remove.Load() {
		// After a crash the next start deletes it.
		_ = t.fs.Remove(tableName(t.Num))
	}
}

var blockPool = sync.Pool{New: func() any { return new([]byte) }}

// block reads block i into buf and checks it.
func (t *table) block(i int, buf *[]byte) ([]byte, error) {
	ref := t.blocks[i]
	*buf = slices.Grow((*buf)[:0], ref.size)[:ref.size]
	if _, err := t.f.ReadAt(*buf, ref.off); err != nil {
		return nil, t.unreadable(err)
	}
	b, sum := (*buf)[:ref.size-4], binary.LittleEndian.Uint32((*buf)[ref.size-4:])
	if crc32.Checksum(b, crcTable) != sum {
		return nil, t.damaged(fmt.Sprintf("wrong checksum of the block at %d", ref.off))
	}
	return b, nil
}

// find returns the block that can have key.
func (t *table) find(key string) int {
	return max(0, sort.Search(len(t.blocks), func(i int) bool { return t.blocks[i].first > key })-1)
}

// get returns nil if the table does not have the key.
func (t *table) get(key string, h uint64) (*entry, error) {
	if key < t.first || key > t.last || !bloomHas(t.bloom, h) {
		return nil, nil
	}
	buf := blockPool.Get().(*[]byte)
	defer blockPool.Put(buf)
	b, err := t.block(t.find(key), buf)
	if err != nil {
		return nil, err
	}
	for r := (reader{b: b}); len(r.b) > 0; {
		k := r.bytes()
		seq, v := r.uvarint(), r.bytes()
		if r.bad {
			return nil, t.damaged("wrong entry")
		}
		if string(k) == key {
			return &entry{key: key, seq: seq >> 1, value: slices.Clone(v), del: seq&1 == 1}, nil
		}
	}
	return nil, nil
}

// check reads all blocks.
func (t *table) check() error {
	var buf []byte
	for i := range t.blocks {
		if _, err := t.block(i, &buf); err != nil {
			return err
		}
	}
	return nil
}

// tableSource reads a sorted list of tables that do not overlap.
type tableSource struct {
	tables []*table
	block  int // the next one of tables[0]
	r      reader
	buf    []byte
	start  string // leave out the keys before it
	e      entry
}

func newTableSource(tables []*table, start string) source {
	i := sort.Search(len(tables), func(i int) bool { return tables[i].last >= start })
	s := &tableSource{tables: tables[i:], start: start}
	if len(s.tables) > 0 {
		s.block = s.tables[0].find(start)
	}
	return s
}

func (s *tableSource) next() (*entry, error) {
	for {
		for len(s.r.b) == 0 {
			if len(s.tables) == 0 {
				return nil, nil
			}
			t := s.tables[0]
			if s.block == len(t.blocks) {
				s.tables, s.block = s.tables[1:], 0
				continue
			}
			b, err := t.block(s.block, &s.buf)
			if err != nil {
				return nil, err
			}
			s.r = reader{b: b}
			s.block++
		}
		k := s.r.bytes()
		seq, v := s.r.uvarint(), s.r.bytes()
		if s.r.bad {
			return nil, s.tables[0].damaged("wrong entry")
		}
		if string(k) < s.start {
			continue
		}
		// The next block overwrites buf, so the value must be used before.
		s.e = entry{key: string(k), seq: seq >> 1, value: v, del: seq&1 == 1}
		return &s.e, nil
	}
}

// reader cuts numbers and strings from b. After a wrong length bad is set and
// everything is empty.
type reader struct {
	b   []byte
	bad bool
}

func (r *reader) uvarint() uint64 {
	n, k := binary.Uvarint(r.b)
	if k <= 0 {
		r.b, r.bad = nil, true
		return 0
	}
	r.b = r.b[k:]
	return n
}

func (r *reader) bytes() []byte {
	n := r.uvarint()
	if n > uint64(len(r.b)) {
		r.b, r.bad = nil, true
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

func appendString[T string | []byte](b []byte, s T) []byte {
	return append(binary.AppendUvarint(b, uint64(len(s))), s...)
}

// hash is FNV-1a with 64 bits. It is part of the file format.
func hash(s string) uint64 {
	h := uint64(14695981039346656037)
	for i := range len(s) {
		h = (h ^ uint64(s[i])) * 1099511628211
	}
	return h
}

// A Bloom filter says "not there" or "maybe there". Both halves of one hash
// give all probes.
func newBloom(hashes []uint64) []byte {
	b := make([]byte, len(hashes)*bloomBits/8+8)
	for _, h := range hashes {
		for i := range uint32(bloomProbe) {
			bit := (uint32(h) + i*uint32(h>>32|1)) % uint32(len(b)*8)
			b[bit/8] |= 1 << (bit % 8)
		}
	}
	return b
}

func bloomHas(b []byte, h uint64) bool {
	for i := range uint32(bloomProbe) {
		bit := (uint32(h) + i*uint32(h>>32|1)) % uint32(len(b)*8)
		if b[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}

var _ io.ReaderAt = disk.Reader(nil)

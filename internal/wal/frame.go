package wal

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"

	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tonywonguf/keel/internal/disk"
)

// A frame is what one sync makes durable:
//
//	header   40 bytes, see putHeader
//	records  type (1 byte), length (uvarint), payload; in the order of the saves
//	padding  0xFF up to the next 4 KiB boundary
//
// The bytes behind the last frame are zero, because a segment is filled with
// zeros before its first use. The padding is not zero, and the header says how
// many sectors of the frame are zero because the data is zero. So after a
// power loss it is visible if a sector of the frame was never written.
const (
	blockSize  = 4096
	headerSize = 40
	magic      = 0x314c454b // "KEL1", little endian

	recState byte = 1 // pb.HardState
	recEntry byte = 2 // pb.Entry
	recMark  byte = 3 // Mark: index, term, received, data

	markSize = 17 // without the data
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type header struct {
	seq     uint64 // number of the frame, 1 for the first one of a data directory
	size    int    // of the frame with header and padding
	records int    // bytes of the records
	zeros   int    // sectors of the frame that are all zero
	bodyCRC uint32 // of everything behind the header
}

func putHeader(b []byte, h header) {
	le := binary.LittleEndian
	le.PutUint32(b[0:], magic)
	le.PutUint32(b[4:], uint32(h.size))
	le.PutUint64(b[8:], h.seq)
	le.PutUint32(b[16:], uint32(h.records))
	le.PutUint32(b[20:], uint32(h.zeros))
	le.PutUint32(b[24:], h.bodyCRC)
	le.PutUint32(b[28:], 0)
	le.PutUint32(b[32:], 0)
	le.PutUint32(b[36:], crc32.Checksum(b[:36], crcTable))
}

// parseHeader returns false if b does not start with an undamaged header.
func parseHeader(b []byte) (header, bool) {
	le := binary.LittleEndian
	if len(b) < headerSize || le.Uint32(b) != magic || le.Uint32(b[36:]) != crc32.Checksum(b[:36], crcTable) {
		return header{}, false
	}
	h := header{
		size: int(le.Uint32(b[4:])), seq: le.Uint64(b[8:]), records: int(le.Uint32(b[16:])),
		zeros: int(le.Uint32(b[20:])), bodyCRC: le.Uint32(b[24:]),
	}
	return h, h.size%blockSize == 0 && h.records <= h.size-headerSize
}

// encodeFrame builds the frame with number seq, in the memory of buf if it fits.
// state is written first, so each frame has the newest term, vote and commit
// index.
func encodeFrame(buf []byte, seq uint64, state *pb.HardState, saves []Save) ([]byte, error) {
	b := append(buf[:0], zeroBlock[:headerSize]...)
	var err error
	if b, err = putMessage(b, recState, state); err != nil {
		return nil, err
	}
	for _, s := range saves {
		if s.Mark != nil {
			m := binary.LittleEndian.AppendUint64(nil, s.Mark.Index)
			m = binary.LittleEndian.AppendUint64(m, s.Mark.Term)
			m = append(m, map[bool]byte{true: 1}[s.Mark.Received])
			b = putRecord(b, recMark, append(m, s.Mark.Data...))
		}
		for _, e := range s.Entries {
			if b, err = putMessage(b, recEntry, e); err != nil {
				return nil, err
			}
		}
	}
	h := header{seq: seq, records: len(b) - headerSize}
	for len(b)%blockSize != 0 {
		b = append(b, 0xFF)
	}
	h.size, h.bodyCRC, h.zeros = len(b), crc32.Checksum(b[headerSize:], crcTable), 0
	putHeader(b, h) // so that the first sector is not zero
	if h.zeros = zeroSectors(b); h.zeros > 0 {
		putHeader(b, h)
	}
	return b, nil
}

func putMessage(b []byte, typ byte, m proto.Message) ([]byte, error) {
	b = append(b, typ)
	b = binary.AppendUvarint(b, uint64(proto.Size(m)))
	return proto.MarshalOptions{UseCachedSize: true}.MarshalAppend(b, m)
}

func putRecord(b []byte, typ byte, payload []byte) []byte {
	b = append(b, typ)
	b = binary.AppendUvarint(b, uint64(len(payload)))
	return append(b, payload...)
}

func zeroSectors(b []byte) int {
	var n int
	for ; len(b) > 0; b = b[disk.SectorSize:] {
		if isZero(b[:disk.SectorSize]) {
			n++
		}
	}
	return n
}

var zeroBlock [blockSize]byte

func isZero(b []byte) bool {
	for len(b) > blockSize {
		if !bytes.Equal(b[:blockSize], zeroBlock[:]) {
			return false
		}
		b = b[blockSize:]
	}
	return bytes.Equal(b, zeroBlock[:len(b)])
}

// parseFrame returns the header and the records of the frame at the start of b,
// or false if there is no complete and undamaged frame.
func parseFrame(b []byte) (header, []byte, bool) {
	h, ok := parseHeader(b)
	if !ok || h.size > len(b) || crc32.Checksum(b[headerSize:h.size], crcTable) != h.bodyCRC {
		return h, nil, false
	}
	return h, b[headerSize : headerSize+h.records], true
}

// eachRecord calls f with each record, in order.
func eachRecord(b []byte, f func(typ byte, payload []byte) error) error {
	for len(b) > 0 {
		n, k := binary.Uvarint(b[1:])
		if k <= 0 || n > uint64(len(b)-1-k) {
			return fmt.Errorf("a record has a wrong length")
		}
		end := 1 + k + int(n)
		if err := f(b[0], b[1+k:end]); err != nil {
			return err
		}
		b = b[end:]
	}
	return nil
}

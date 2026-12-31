package record

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"slices"
)

// 4 byte crc + 4 byte length
const HeaderBytes = 8

var ErrIncomplete = errors.New("incomplete record")

// crc doesn't match
var ErrCorrupt = errors.New("corrupt record")

// encodes payload as a record and adds it to the end of dst
func Append(dst, payload []byte) []byte {
	length := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
	body := slices.Concat(length, payload)
	checksum := crc32.ChecksumIEEE(body)
	dst = binary.BigEndian.AppendUint32(dst, checksum)
	dst = append(dst, body...)
	return dst
}

// returns the payload size 
func PayloadBytes(header []byte) uint32 {
	return binary.BigEndian.Uint32(header[4:])
}

// returns the payload of the first record in buf, and the bytes that come after that record.
func Decode(buf []byte) (payload, rest []byte, err error) {
	if len(buf) < HeaderBytes {
		return nil, nil, ErrIncomplete
	}
	recordEnd := HeaderBytes + int(PayloadBytes(buf))
	if recordEnd > len(buf) {
		return nil, nil, ErrIncomplete
	}

	storedCrc := binary.BigEndian.Uint32(buf[:4])
	computedCrc := crc32.ChecksumIEEE(buf[4:recordEnd])
	if storedCrc != computedCrc {
		return nil, nil, ErrCorrupt
	}

	// the third index limits the capacity, so appending to payload can't overwrite the next record
	payload = buf[HeaderBytes:recordEnd:recordEnd]
	rest = buf[recordEnd:]
	return payload, rest, nil
}

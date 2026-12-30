package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
)

// 4 byte crc + 4 byte length
const headerSize int = 8

// the bytes were read fine but aren't a valid record (torn write, bad length, bad CRC).
// kept separate from I/O errors, since recovery truncates on this and must never truncate on those
var errCorrupt = errors.New("corrupt record")

func encodeRecord(b []byte) ([] byte) {
	n := len(b)
	length := make([] byte, 4)
	binary.BigEndian.PutUint32(length, uint32(n))

	payload := b

	combined := slices.Concat(length, payload)
	checksum := crc32.ChecksumIEEE(combined)
	checksumBytes := make([] byte, 4)
	binary.BigEndian.PutUint32(checksumBytes, checksum)

	// create frame in the shape [crc checksum] [length] [payload]
	return slices.Concat(checksumBytes, length, payload)
}

// like io.ReadFull, but running out of file is errCorrupt. real I/O errors are returned as-is
func readFullRecord(r io.Reader, buf []byte) error {
	_, err := io.ReadFull(r, buf)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: record is cut short", errCorrupt)
	}
	return err
}

// reads a segment record at byteOffset, checks and validates CRC, checks the length, returns the data.
// returns errCorrupt if the record is invalid, any other error means the read itself failed
func readSegmentRecord(byteOffset int, segmentFp *os.File) ([]byte, error) {
	info, err := segmentFp.Stat()
	if err != nil {
		return nil, err
	}
	bytesLeft := info.Size() - int64(byteOffset)

	// has its own cursor and uses ReadAt, so concurrent reads of the same file don't interfere
	record := io.NewSectionReader(segmentFp, int64(byteOffset), bytesLeft)

	storedCrc := make([] byte, 4)
	if err := readFullRecord(record, storedCrc); err != nil {
		return nil, err
	}
	length := make([] byte, 4)
	if err := readFullRecord(record, length); err != nil {
		return nil, err
	}

	n := binary.BigEndian.Uint32(length)
	// checked against the file and not MaxPayloadBytes, since lowering that
	// would make recovery truncate valid records that were written before
	if int64(n) > bytesLeft - int64(headerSize) {
		return nil, fmt.Errorf("%w: length runs past the end of the file", errCorrupt)
	}

	data := make([] byte, int(n))
	if err := readFullRecord(record, data); err != nil {
		return nil, err
	}

	combined := slices.Concat(length, data)
	checksum := crc32.ChecksumIEEE(combined)
	recomputedCrc := make([] byte, 4)
	binary.BigEndian.PutUint32(recomputedCrc, checksum)

	if !slices.Equal(storedCrc, recomputedCrc) {
		return nil, fmt.Errorf("%w: recomputed crc does not match", errCorrupt)
	}

	return data, nil
}

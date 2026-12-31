package storage

import (
	"errors"
	"fmt"
	"io"
	"os"

	"message-broker/internal/record"
)

const headerSize = record.HeaderBytes

// the bytes were read fine but aren't a valid record (torn write, bad length, bad CRC).
// kept separate from I/O errors, since recovery truncates on this and must never truncate on those.
var errCorrupt = errors.New("corrupt record")

// reads a segment record at byteOffset, checks and validates CRC, checks the length, returns the data.
// returns errCorrupt if the record is invalid, any other error means the read itself failed
func readSegmentRecord(byteOffset int, segmentFp *os.File) ([]byte, error) {
	info, err := segmentFp.Stat()
	if err != nil {
		return nil, err
	}
	bytesLeft := info.Size() - int64(byteOffset)

	// uses ReadAt instead of the file's cursor, so concurrent reads of the same file don't interfere
	header := make([]byte, headerSize)
	if err := readFullAt(segmentFp, header, byteOffset); err != nil {
		return nil, err
	}

	n := int64(record.PayloadBytes(header))
	// checked against the file and not MaxPayloadBytes, since lowering that
	// would make recovery truncate valid records that were written before
	if n > bytesLeft - int64(headerSize) {
		return nil, fmt.Errorf("%w: length runs past the end of the file", errCorrupt)
	}

	frame := make([]byte, headerSize+int(n))
	copy(frame, header)
	if err := readFullAt(segmentFp, frame[headerSize:], byteOffset+headerSize); err != nil {
		return nil, err
	}

	data, _, err := record.Decode(frame)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errCorrupt, err)
	}
	return data, nil
}

// fills buf from byteOffset. running out of file is errCorrupt, real I/O errors are returned as-is
func readFullAt(segmentFp *os.File, buf []byte, byteOffset int) error {
	_, err := io.ReadFull(io.NewSectionReader(segmentFp, int64(byteOffset), int64(len(buf))), buf)
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: record is cut short", errCorrupt)
	}
	return err
}

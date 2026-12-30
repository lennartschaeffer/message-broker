package storage

import (
	"errors"
	"os"
)

// reads records from the start of a segment until the end or the first corrupt record.
// an I/O error is returned instead, so callers never truncate because of a failed read.
// returns the byte position of each valid record, where the valid data ends, and the file size
func scanSegment(segmentPath string) (bytePositions []int, validBytes int, size int, err error) {
	segmentFp, err := os.Open(segmentPath)
	if err != nil {
		return nil, 0, 0, err
	}
	defer segmentFp.Close()

	info, err := segmentFp.Stat()
	if err != nil {
		return nil, 0, 0, err
	}
	size = int(info.Size())

	for validBytes < size {
		data, err := readSegmentRecord(validBytes, segmentFp)
		if errors.Is(err, errCorrupt) {
			break
		}
		if err != nil { // the read failed, which says nothing about whether the data is valid
			return nil, 0, 0, err
		}
		bytePositions = append(bytePositions, validBytes)
		validBytes += headerSize + len(data)
	}

	return bytePositions, validBytes, size, nil
}

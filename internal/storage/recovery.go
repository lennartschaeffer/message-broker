package storage

import (
	"errors"
	"fmt"
	"os"
)

// rebuilds a sealed segment's index if it's missing
func (l *Log) repairSealedSegment(baseOffset int) error {
	_, err := os.Stat(l.indexPath(baseOffset))
	if err == nil {
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	segmentPath := l.segmentPath(baseOffset)
	bytePositions, validBytes, size, err := scanSegment(segmentPath)
	if err != nil {
		return err
	}
	// only the last segment can have a torn write
	if validBytes != size {
		return fmt.Errorf("%w in %s at byte %d", errCorrupt, segmentPath, validBytes)
	}
	_, _, err = l.rebuildIndex(baseOffset, bytePositions)
	return err
}

// cuts off any corrupt data at the end of the last segment, and always rebuilds its index.
// returns the number of records, the number of index entries, and the position of the last indexed record
func (l *Log) repairLastSegment(baseOffset int) (logEntries int, indexEntries int, lastIndexedPos int, err error) {
	segmentPath := l.segmentPath(baseOffset)
	bytePositions, validBytes, size, err := scanSegment(segmentPath)
	if err != nil {
		return 0, 0, 0, err
	}
	if validBytes != size {
		if err := os.Truncate(segmentPath, int64(validBytes)); err != nil {
			return 0, 0, 0, err
		}
	}
	// if the process was killed between write and sync, the scan may have read records that are only in the
	// page cache. sync them (and the truncate) before anyone can read them.
	if err := syncPath(segmentPath); err != nil {
		return 0, 0, 0, err
	}

	indexEntries, lastIndexedPos, err = l.rebuildIndex(baseOffset, bytePositions)
	return len(bytePositions), indexEntries, lastIndexedPos, err
}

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

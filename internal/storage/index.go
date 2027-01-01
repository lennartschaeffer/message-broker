package storage

import (
	"encoding/binary"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// 4 byte offset + 4 byte position
const indexEntrySize int = 8

func mmapIndex(index *os.File, size int, prot int) ([]byte, error) {
	if size == 0 {
		return nil, nil
	} // mmap rejects a length of 0
	return unix.Mmap(int(index.Fd()), 0, size, prot, unix.MAP_SHARED)
}

func (s *Segment) unmapIndex() error {
	if s.indexMm == nil {
		return nil
	}
	err := unix.Munmap(s.indexMm)
	s.indexMm = nil
	return err
}

// maps a segment's index. a sealed index is mapped as it is, the active one still has to grow,
// so its file is extended to the largest size it can reach
func (l *Log) openIndexMm(index *os.File, active bool) ([]byte, error) {
	info, err := index.Stat()
	if err != nil {
		return nil, err
	}
	size := int(info.Size())
	if !active {
		return mmapIndex(index, size, unix.PROT_READ)
	}

	// entries are at least IndexIntervalBytes apart, plus one for the first record, so this is the most a segment can have.
	// max() in case MaxSegmentBytes was lowered since the index was written
	size = max(size, (l.cfg.MaxSegmentBytes/l.cfg.IndexIntervalBytes+1)*indexEntrySize)
	if err := index.Truncate(int64(size)); err != nil {
		return nil, err
	}
	return mmapIndex(index, size, unix.PROT_READ|unix.PROT_WRITE)
}

// binary searches the index for the last entry at or before relativeOffset.
// returns the last entry's offset value, bytePosition in the log (pos), and any errors
func (s *Segment) lookup(relativeOffset int) (entryOffset int, pos int, err error) {
	// if sealing failed partway, the index may have been unmapped and not mapped again
	if s.indexEntries*indexEntrySize > len(s.indexMm) {
		return 0, 0, fmt.Errorf("index %s isn't mapped, reopen the log to rebuild it", s.index.Name())
	}

	entryOffset = -1 // the best match so far
	lo := 0
	hi := s.indexEntries - 1 // the active index is preallocated, so only the first indexEntries are real

	for lo <= hi {
		m := (lo + hi) / 2
		idxRecord := s.indexMm[m*indexEntrySize : (m+1)*indexEntrySize]
		offsetVal := int(binary.BigEndian.Uint32(idxRecord[:4]))

		if offsetVal <= relativeOffset {
			entryOffset = offsetVal
			pos = int(binary.BigEndian.Uint32(idxRecord[4:]))
			lo = m + 1
		} else {
			hi = m - 1
		}
	}

	if entryOffset == -1 { //didnt find it in the index
		return 0, 0, fmt.Errorf("invalid index %s: no entry at or before offset %d", s.index.Name(), s.baseOffset+relativeOffset)
	}
	return entryOffset, pos, nil
}

// sparse indexing, we only store a record in the index every IndexIntervalBytes (or if its the first one)
func shouldIndex(pos int, lastIndexedPos int, intervalBytes int) bool {
	return pos == 0 || pos-lastIndexedPos >= intervalBytes
}

// writes the index to a temp file and renames it into place, so a crash never leaves a partial file at the real index path
// returns the number of index entries, and the position of the last indexed record
func (l *Log) rebuildIndex(baseOffset int, bytePositions []int) (indexEntries int, lastIndexedPos int, err error) {
	var records []byte
	for i, bytePosition := range bytePositions {
		if shouldIndex(bytePosition, lastIndexedPos, l.cfg.IndexIntervalBytes) {
			records = binary.BigEndian.AppendUint32(records, uint32(i)) // i is the relative offset
			records = binary.BigEndian.AppendUint32(records, uint32(bytePosition))
			lastIndexedPos = bytePosition
			indexEntries++
		}
	}

	// fixed name, so a temp file left by a crash gets overwritten by the next rebuild
	indexPath := l.indexPath(baseOffset)
	tmpPath := indexPath + ".tmp"
	if err := writeAndSync(tmpPath, records); err != nil {
		os.Remove(tmpPath)
		return 0, 0, err
	}
	if err := os.Rename(tmpPath, indexPath); err != nil {
		os.Remove(tmpPath)
		return 0, 0, err
	}

	// the rename itself is only durable once the directory is synced
	return indexEntries, lastIndexedPos, syncPath(l.indexDir())
}

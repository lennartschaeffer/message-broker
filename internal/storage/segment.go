package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"slices"

	"golang.org/x/sys/unix"

	"message-broker/internal/record"
)

type Segment struct {
	baseOffset        int
	log               *os.File
	index             *os.File
	indexMm           []byte
	lastIndexedPos    int // position in the log of the last indexed record, only used while the segment is active
	indexEntries      int // number of real entries in the index, the rest of an active index is preallocated zeros
	segmentLogBytes   int // bytes in the log file, so also the position of the next record
	segmentLogEntries int // number of records in segment
}

func (s *Segment) Close() error {
	return errors.Join(s.unmapIndex(), s.log.Close(), s.index.Close())
}

// flushes the log and index, cuts off the index's unused preallocated space, and maps it again as read-only.
// unmaps before truncating, since touching mapped pages past the end of the file crashes with SIGBUS
func (s *Segment) seal() error {
	// recovery only repairs the last segment, so all records have to be on disk before a new one is added
	if err := s.log.Sync(); err != nil {
		return err
	}

	if err := unix.Msync(s.indexMm, unix.MS_SYNC); err != nil {
		return err
	}
	if err := s.unmapIndex(); err != nil {
		return err
	}

	indexSize := s.indexEntries * indexEntrySize
	if err := s.index.Truncate(int64(indexSize)); err != nil {
		return err
	}
	if err := s.index.Sync(); err != nil {
		return err
	} // persists the new size

	var err error
	s.indexMm, err = mmapIndex(s.index, indexSize, unix.PROT_READ)
	return err
}

func (seg *Segment) write(frame []byte) error {
	_, err := seg.log.Write(frame)
	return err
}

func (seg *Segment) sync() error {
	return seg.log.Sync()
}

// makes the record that was just written visible to readers, by updating the index and counters.
// the caller has to hold the segment lock
func (seg *Segment) commit(frameBytes int, indexIntervalBytes int) {
	if shouldIndex(seg.segmentLogBytes, seg.lastIndexedPos, indexIntervalBytes) {
		relativeOffsetBytes := make([]byte, 4)
		bytePosition := make([]byte, 4)
		relativeOffset := seg.segmentLogEntries // store the relative offset so that we need less bytes per record
		binary.BigEndian.PutUint32(relativeOffsetBytes, uint32(relativeOffset))
		binary.BigEndian.PutUint32(bytePosition, uint32(seg.segmentLogBytes))
		idxRecord := slices.Concat(relativeOffsetBytes, bytePosition)

		copy(seg.indexMm[seg.indexEntries*indexEntrySize:], idxRecord)
		seg.indexEntries++
		seg.lastIndexedPos = seg.segmentLogBytes
	}

	seg.segmentLogEntries++
	seg.segmentLogBytes += frameBytes
}

// returns the record at relativeOffset, which has to exist in this segment
func (s *Segment) read(relativeOffset int) ([]byte, error) {
	current, pos, err := s.lookup(relativeOffset)
	if err != nil {
		return nil, err
	}

	// go to the closest record in the log file, iterate until we reached the right offset
	for {
		data, err := readSegmentRecord(pos, s.log)
		if err != nil {
			return nil, err
		}

		if current == relativeOffset {
			return data, nil
		}

		current++
		pos += headerSize + len(data)
	}
}

// returns where in the log file a batch starting at relativeOffset is, and its size in bytes.
// relativeOffset has to exist in this segment
func (s *Segment) findBatch(relativeOffset, maxBytes int) (pos, size int, err error) {
	current, pos, err := s.lookup(relativeOffset)
	if err != nil {
		return 0, 0, err
	}

	header := make([]byte, headerSize)
	for {
		if err := readFullAt(s.log, header, pos); err != nil {
			return 0, 0, err
		}
		recordBytes := headerSize + int(record.PayloadBytes(header))
		// the file can be longer than this, but anything after it isn't committed
		bytesLeft := s.segmentLogBytes - pos
		if recordBytes > bytesLeft {
			return 0, 0, fmt.Errorf("%w: length runs past the end of the segment", errCorrupt)
		}

		if current == relativeOffset {
			size = max(maxBytes, recordBytes) // at least one whole record
			size = min(size, bytesLeft)
			return pos, size, nil
		}
		current++
		pos += recordBytes
	}
}

// opens a segment's log and index, creating them if they don't exist.
// the caller sets segmentLogEntries, indexEntries and lastIndexedPos
func (l *Log) openSegment(baseOffset int, active bool) (*Segment, error) {
	flags := os.O_RDWR | os.O_APPEND | os.O_CREATE
	log, err := os.OpenFile(l.segmentPath(baseOffset), flags, 0644)
	if err != nil {
		return nil, err
	}
	info, err := log.Stat()
	if err != nil {
		log.Close()
		return nil, err
	}
	index, err := os.OpenFile(l.indexPath(baseOffset), os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		log.Close()
		return nil, err
	}
	// index is read/written through memory mapping
	indexMm, err := l.openIndexMm(index, active)
	if err != nil {
		log.Close()
		index.Close()
		return nil, fmt.Errorf("mmap index: %w", err)
	}
	return &Segment{baseOffset: baseOffset, log: log, index: index, segmentLogBytes: int(info.Size()), indexMm: indexMm}, nil
}

// opens all segments, with the last one as the active one. the other arguments describe that last segment.
// if it fails, the caller has to close the segments that were already opened
func (l *Log) openSegments(baseOffsets []int, logEntries int, indexEntries int, lastIndexedPos int) error {
	last := len(baseOffsets) - 1
	for i, baseOffset := range baseOffsets {
		seg, err := l.openSegment(baseOffset, i == last)
		if err != nil {
			return err
		}
		if i == last {
			seg.segmentLogEntries = logEntries
			seg.indexEntries = indexEntries
			seg.lastIndexedPos = lastIndexedPos
		} else {
			seg.segmentLogEntries = baseOffsets[i+1] - baseOffset
			// a sealed index has no preallocated space, so its size says how many entries it has
			seg.indexEntries = len(seg.indexMm) / indexEntrySize
		}
		l.segments = append(l.segments, seg)
	}
	return nil
}

// creates a new empty segment and makes it the active one
func (l *Log) addSegment(baseOffset int) error {
	seg, err := l.openSegment(baseOffset, true)
	if err != nil {
		return err
	}
	// the file was just created, so persist its name too
	if err := syncPath(l.segmentDir()); err != nil {
		seg.Close()
		return err
	}
	l.segments = append(l.segments, seg)
	return nil
}

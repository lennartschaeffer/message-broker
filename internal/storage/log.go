// Package storage implements a crash-safe, append-only log split into segments
package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

type Config struct {
	MaxPayloadBytes int
	MaxSegmentBytes int
	MaxLogBytes int
	IndexIntervalBytes int // minimum distance in the log between two indexed records
}

func (c Config) validate() error {
	// every record Append allows has to fit in a segment
	if largest := headerSize + c.MaxPayloadBytes; largest > c.MaxSegmentBytes {
		return fmt.Errorf("MaxSegmentBytes (%d) is too small for the largest record (%d)", c.MaxSegmentBytes, largest)
	}
	// forgetting to set it would delete everything but the active segment
	if c.MaxLogBytes <= 0 {
		return fmt.Errorf("MaxLogBytes (%d) must be positive", c.MaxLogBytes)
	}
	// the index capacity is calculated by dividing by it
	if c.IndexIntervalBytes <= 0 {
		return fmt.Errorf("IndexIntervalBytes (%d) must be positive", c.IndexIntervalBytes)
	}
	return nil
}

type Log struct{
	dir string
	cfg Config
	segments []*Segment
	failure error // set by the first failed append, after which all appends are rejected
}

var errOffsetNotFound = errors.New("offset not found")

// the log can't be appended to until it's reopened, which runs recovery
var errLogFailed = errors.New("log failed, reopen it to append again")

// closes every segment's files
func (l *Log) Close() error {
	var errs []error
	for _, seg := range l.segments {
		errs = append(errs, seg.Close())
	}
	return errors.Join(errs...)
}

func (l *Log) segmentDir() string { return filepath.Join(l.dir, "segments") }
func (l *Log) indexDir() string { return filepath.Join(l.dir, "indexes") }

// a segment and its index always share the same base name, derived from the base offset
func (l *Log) segmentPath(baseOffset int) string {
	return filepath.Join(l.segmentDir(), fmt.Sprintf("%020d.log", baseOffset))
}

func (l *Log) indexPath(baseOffset int) string {
	return filepath.Join(l.indexDir(), fmt.Sprintf("%020d.index", baseOffset))
}

func (l *Log) activeSegment() *Segment {
	return l.segments[len(l.segments)-1]
}

// the offset the next appended record will get
func (l *Log) nextOffset() int {
	active := l.activeSegment()
	return active.baseOffset + active.segmentLogEntries
}

// opens the log stored in dir, creating it if it doesn't exist, and recovers from any earlier crash
func Open(dir string, cfg Config) (*Log, error) {
	if err := cfg.validate(); err != nil { return nil, err }

	l := &Log{dir: dir, cfg: cfg}

	if err := os.MkdirAll(l.segmentDir(), 0755); err != nil { return nil, err }
	if err := os.MkdirAll(l.indexDir(), 0755); err != nil { return nil, err }

	// sort segments by offset (works since theyre zero padded)
	segmentEntries, err := os.ReadDir(l.segmentDir())
	if err != nil { return nil, err }

	var baseOffsets []int
	for _, entry := range segmentEntries {
		baseOffset, err := strconv.Atoi(strings.TrimSuffix(entry.Name(), ".log"))
		if err != nil {
			return nil, fmt.Errorf("couldnt convert segment name %q to int", entry.Name())
		}
		// paths are derived from the base offset, so the name has to be exactly what we'd generate
		if entry.Name() != filepath.Base(l.segmentPath(baseOffset)) {
			return nil, fmt.Errorf("unexpected segment name %q", entry.Name())
		}
		baseOffsets = append(baseOffsets, baseOffset)
	}

	if len(baseOffsets) == 0 {
		if err := l.addSegment(0); err != nil { return nil, err }
		return l, nil
	}

	last := len(baseOffsets)-1

	// rebuild missing indexes. the last segment is skipped, its index is always rebuilt below
	for _, baseOffset := range baseOffsets[:last] {
		_, err := os.Stat(l.indexPath(baseOffset))
		if err == nil { continue }
		if !errors.Is(err, os.ErrNotExist) { return nil, err }

		segmentPath := l.segmentPath(baseOffset)
		bytePositions, validBytes, size, err := scanSegment(segmentPath)
		if err != nil { return nil, err }
		// only the last segment can have a torn write
		if validBytes != size {
			return nil, fmt.Errorf("%w in %s at byte %d", errCorrupt, segmentPath, validBytes)
		}
		if _, _, err := l.rebuildIndex(baseOffset, bytePositions); err != nil { return nil, err }
	}

	// check last segment for any corrupt data, and truncate it
	lastPath := l.segmentPath(baseOffsets[last])
	bytePositions, validBytes, size, err := scanSegment(lastPath)
	if err != nil { return nil, err }
	if validBytes != size {
		if err := os.Truncate(lastPath, int64(validBytes)); err != nil { return nil, err }
	}
	// if the process was killed between write and sync, the scan may have read records that are only in the
	// page cache. sync them (and the truncate) before anyone can read them.
	if err := syncPath(lastPath); err != nil { return nil, err }
	indexEntries, lastIndexedPos, err := l.rebuildIndex(baseOffsets[last], bytePositions)
	if err != nil { return nil, err }

	// all indexes are in place now, so the files can be opened
	for i, baseOffset := range baseOffsets {
		seg, err := l.openSegment(baseOffset, i == last)
		if err != nil {
			l.Close()
			return nil, err
		}
		if i == last {
			seg.segmentLogEntries = len(bytePositions)
			seg.indexEntries = indexEntries
			seg.lastIndexedPos = lastIndexedPos
		} else {
			seg.segmentLogEntries = baseOffsets[i+1] - baseOffset
			// a sealed index has no preallocated space, so its size says how many entries it has
			seg.indexEntries = len(seg.indexMm) / indexEntrySize
		}
		l.segments = append(l.segments, seg)
	}

	return l, nil
}

// adds a record to the end of the log and returns its offset.
// if that fails partway, the files may not match what's in memory anymore, so this and all later
// appends return errLogFailed until the log is reopened. the failed step is never retried: after a
// failed fsync the kernel may have dropped the unwritten data, so a second fsync could wrongly succeed
func (l *Log) Append(b [] byte) (int, error) {
	if l.failure != nil {
		return 0, l.failure
	}
	// checked before anything is touched, so this doesn't fail the log
	if len(b) > l.cfg.MaxPayloadBytes {
		return 0, errors.New("data exceeds maximum byte size")
	}
	offset, err := l.appendRecord(b)
	if err != nil {
		l.failure = fmt.Errorf("%w: %w", errLogFailed, err)
		return 0, l.failure
	}
	return offset, nil
}

// delete oldest segments as long as the rest still puts us above / on the size limit
func (l *Log) enforceRetention() (error) {
	totalSize := 0
	for _, seg := range l.segments { totalSize += seg.segmentLogBytes }
	for len(l.segments) > 1 && totalSize - l.segments[0].segmentLogBytes >= l.cfg.MaxLogBytes {
		firstLog := l.segments[0]
		totalSize -= firstLog.segmentLogBytes
		l.segments = slices.Delete(l.segments, 0, 1)
		firstLog.Close()
		if err := os.Remove(firstLog.index.Name()); err != nil {
			return err
		}
		if err := os.Remove(firstLog.log.Name()); err != nil {
			return err
		}
		// fsync directories
		if err := syncPath(l.indexDir()); err != nil {
			return err
		}
		if err := syncPath(l.segmentDir()); err != nil {
			return err
		}
	}
	return nil
}

func (l *Log) roll() (error) {
	offset := l.nextOffset()
	seg := l.activeSegment()
	// seal before adding the new segment: after a crash in between, this is still the last segment,
	// so its index gets rebuilt. the other way round it could keep its preallocated zeros
	if err := seg.seal(); err != nil {
		return err
	}
	if err := l.addSegment(offset); err != nil {
		return err
	}
	return nil
}

func (seg *Segment) append(frame []byte, indexIntervalBytes int) (error) {
	// write and sync each segment record
	if _, err := seg.log.Write(frame); err != nil {
		return err
	}
	if err := seg.log.Sync(); err != nil {
		return err
	}

	// sparse indexing, we only store a record in the index every IndexIntervalBytes (or if its the first one)
	if seg.indexEntries == 0 || seg.segmentLogBytes - seg.lastIndexedPos >= indexIntervalBytes {
		relativeOffsetBytes := make([] byte, 4)
		bytePosition := make([] byte, 4)
		relativeOffset := seg.segmentLogEntries // store the relative offset so that we need less bytes per record
		binary.BigEndian.PutUint32(relativeOffsetBytes, uint32(relativeOffset))
		binary.BigEndian.PutUint32(bytePosition, uint32(seg.segmentLogBytes))
		idxRecord := slices.Concat(relativeOffsetBytes, bytePosition)

		copy(seg.indexMm[seg.indexEntries*indexEntrySize:], idxRecord)
		seg.indexEntries++
		seg.lastIndexedPos = seg.segmentLogBytes
	}

	seg.segmentLogEntries++
	seg.segmentLogBytes += len(frame)
	return nil
}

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

// does the actual append, rolling to a new segment if needed. only called by Append, which handles errors
func (l *Log) appendRecord(b []byte) (int, error) {

	frame := encodeRecord(b)
	offset := l.nextOffset()
	seg := l.activeSegment()

	// if this record will exceeds the max limit of the segment, make a new one and add it there
	if len(frame) + seg.segmentLogBytes > l.cfg.MaxSegmentBytes {
		if err := l.roll(); err != nil {
			return 0, err
		}
		if err := l.enforceRetention(); err != nil {
			return 0, err
		}
		seg = l.activeSegment() 
	}

	if err := seg.append(frame, l.cfg.IndexIntervalBytes); err != nil {
		return 0, err
	}

	return offset, nil
}


func (l *Log) findSegment(offset int) (*Segment, error) {
	// the target segment will be the last segment where the base offset is <= offset
	var targetSegment *Segment
	for _, seg := range l.segments {
		if seg.baseOffset <= offset {
			targetSegment = seg
		}
	}
	if targetSegment == nil {
		return nil, errOffsetNotFound
	}
	return targetSegment, nil
}

// returns the record at offset, or errOffsetNotFound if there is none.
// any other error means the record should exist but couldn't be read
func (l *Log) Read(offset int) ([]byte, error) {
	if offset < 0 || offset >= l.nextOffset() {
		return nil, errOffsetNotFound
	}

	seg, err := l.findSegment(offset)
	if err != nil { return nil, err }

	relativeOffset := offset - seg.baseOffset

	return seg.read(relativeOffset)
}

package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// 4 byte crc + 4 byte length
const headerSize int = 8

// 4 byte offset + 4 byte position
const indexEntrySize int = 8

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

type Segment struct {
	baseOffset int
	log *os.File
	index *os.File
	indexMm []byte 
	lastIndexedPos int // position in the log of the last indexed record, only used while the segment is active
	indexEntries int // number of real entries in the index, the rest of an active index is preallocated zeros
	segmentLogBytes int // bytes in the log file, so also the position of the next record
	segmentLogEntries int // number of records in segment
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

func (s *Segment) Close() error {
	return errors.Join(s.unmapIndex(), s.log.Close(), s.index.Close())
}

func mmapIndex(index *os.File, size int, prot int) ([]byte, error) {
	if size == 0 { return nil, nil } // mmap rejects a length of 0
	return unix.Mmap(int(index.Fd()), 0, size, prot, unix.MAP_SHARED)
}

func (s *Segment) unmapIndex() error {
	if s.indexMm == nil { return nil }
	err := unix.Munmap(s.indexMm)
	s.indexMm = nil
	return err
}

// flushes the log and index, cuts off the index's unused preallocated space, and maps it again as read-only.
// unmaps before truncating, since touching mapped pages past the end of the file crashes with SIGBUS
func (s *Segment) seal() error {
	// recovery only repairs the last segment, so all records have to be on disk before a new one is added
	if err := s.log.Sync(); err != nil { return err }

	if err := unix.Msync(s.indexMm, unix.MS_SYNC); err != nil { return err }
	if err := s.unmapIndex(); err != nil { return err }

	indexSize := s.indexEntries * indexEntrySize
	if err := s.index.Truncate(int64(indexSize)); err != nil { return err }
	if err := s.index.Sync(); err != nil { return err } // persists the new size

	var err error
	s.indexMm, err = mmapIndex(s.index, indexSize, unix.PROT_READ)
	return err
}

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

// maps a segment's index. a sealed index is mapped as it is, the active one still has to grow,
// so its file is extended to the largest size it can reach
func (l *Log) openIndexMm(index *os.File, active bool) ([]byte, error) {
	info, err := index.Stat()
	if err != nil { return nil, err }
	size := int(info.Size())
	if !active { return mmapIndex(index, size, unix.PROT_READ) }

	// entries are at least IndexIntervalBytes apart, plus one for the first record, so this is the most a segment can have.
	// max() in case MaxSegmentBytes was lowered since the index was written
	size = max(size, (l.cfg.MaxSegmentBytes / l.cfg.IndexIntervalBytes + 1) * indexEntrySize)
	if err := index.Truncate(int64(size)); err != nil { return nil, err }
	return mmapIndex(index, size, unix.PROT_READ | unix.PROT_WRITE)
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
	index, err := os.OpenFile(l.indexPath(baseOffset), os.O_RDWR | os.O_CREATE, 0644)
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

// writes the index to a temp file and renames it into place, so a crash never leaves a partial file at the real index path
// returns the number of index entries, and the position of the last indexed record
func (l *Log) rebuildIndex(baseOffset int, bytePositions []int) (indexEntries int, lastIndexedPos int, err error) {
	var records []byte
	for i, bytePosition := range bytePositions {
		// has to be the same rule as in Append, so a rebuilt index is identical to the original
		if i == 0 || bytePosition - lastIndexedPos >= l.cfg.IndexIntervalBytes {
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
		return 0,0,err
	}
	if err := os.Rename(tmpPath, indexPath); err != nil {
		os.Remove(tmpPath)
		return 0,0,err
	}

	// the rename itself is only durable once the directory is synced
	return indexEntries, lastIndexedPos, syncPath(l.indexDir())
}

func writeAndSync(path string, data []byte) error {
	fp, err := os.Create(path)
	if err != nil {
		return err
	}
	defer fp.Close()

	if _, err := fp.Write(data); err != nil {
		return err
	}
	if err := fp.Sync(); err != nil {
		return err
	}
	return fp.Close()
}

// fsyncs an existing file or directory
func syncPath(path string) error {
	fd, err := os.Open(path)
	if err != nil {
		return err
	}
	defer fd.Close()
	return fd.Sync()
}

// the bytes were read fine but aren't a valid record (torn write, bad length, bad CRC).
// kept separate from I/O errors, since recovery truncates on this and must never truncate on those
var errCorrupt = errors.New("corrupt record")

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

// does the actual append, rolling to a new segment if needed. only called by Append, which handles errors
func (l *Log) appendRecord(b []byte) (int, error) {
	n := len(b)
	length := make([] byte, 4)
	binary.BigEndian.PutUint32(length, uint32(n))

	payload := b

	combined := slices.Concat(length, payload)
	checksum := crc32.ChecksumIEEE(combined)
	checksumBytes := make([] byte, 4)
	binary.BigEndian.PutUint32(checksumBytes, checksum)

	// create frame in the shape [crc checksum] [length] [payload]
	frame := slices.Concat(checksumBytes, length, payload)

	offset := l.nextOffset()
	seg := l.activeSegment()

	// if this record will exceeds the max limit of the segment, make a new one and add it there
	if len(frame) + seg.segmentLogBytes > l.cfg.MaxSegmentBytes {
		// seal before adding the new segment: after a crash in between, this is still the last segment,
		// so its index gets rebuilt. the other way round it could keep its preallocated zeros
		if err := seg.seal(); err != nil {
			return 0, err
		}
		if err := l.addSegment(offset); err != nil {
			return 0, err
		}
		seg = l.activeSegment()
		// delete oldest segments as long as the rest still puts us above / on the size limit
		totalSize := 0
		for _, seg := range l.segments { totalSize += seg.segmentLogBytes }
		for len(l.segments) > 1 && totalSize - l.segments[0].segmentLogBytes >= l.cfg.MaxLogBytes {
			firstLog := l.segments[0]
			totalSize -= firstLog.segmentLogBytes
			l.segments = slices.Delete(l.segments, 0, 1)
			firstLog.Close()
			// remove index then log, since we can always rebuild idex
			if err := os.Remove(firstLog.index.Name()); err != nil {
				return 0, err
			}
			if err := os.Remove(firstLog.log.Name()); err != nil {
				return 0, err
			}
			// fsync directories
			if err := syncPath(l.indexDir()); err != nil {
				return 0, err
			}
			if err := syncPath(l.segmentDir()); err != nil {
				return 0, err
			}
		}
	}

	// write and sync each segment record
	if _, err := seg.log.Write(frame); err != nil {
		return 0, err
	}
	if err := seg.log.Sync(); err != nil {
		return 0, err
	}

	// only store a record in the index every IndexIntervalBytes (or if its the first one)
	if seg.indexEntries == 0 || seg.segmentLogBytes - seg.lastIndexedPos >= l.cfg.IndexIntervalBytes {
		relativeOffsetBytes := make([] byte, 4) 
		bytePosition := make([] byte, 4)
		relativeOffset := offset - seg.baseOffset // store the relative offset so that we need less bytes per record
		binary.BigEndian.PutUint32(relativeOffsetBytes, uint32(relativeOffset))
		binary.BigEndian.PutUint32(bytePosition, uint32(seg.segmentLogBytes))
		idxRecord := slices.Concat(relativeOffsetBytes, bytePosition)

		// since the index is mmapped, we need to write to the mmap, not the file
		copy(seg.indexMm[seg.indexEntries*indexEntrySize:], idxRecord)
		seg.indexEntries++
		seg.lastIndexedPos = seg.segmentLogBytes
	}

	seg.segmentLogEntries++
	seg.segmentLogBytes += len(frame)

	return offset, nil
}

// returns the record at offset, or errOffsetNotFound if there is none.
// any other error means the record should exist but couldn't be read
func (l *Log) Read(offset int) ([]byte, error) {
	if offset < 0 || offset >= l.nextOffset() {
		return nil, errOffsetNotFound
	}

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

	// the active index is preallocated, so only the first indexEntries are real
	entries := targetSegment.indexEntries

	// if sealing failed partway, the index may have been unmapped and not mapped again
	if entries*indexEntrySize > len(targetSegment.indexMm) {
		return nil, fmt.Errorf("index %s isn't mapped, reopen the log to rebuild it", targetSegment.index.Name())
	}

	/**
		binary search the index for the largest offset that is <= the target offset

		while lo <= hi
			calc m
			if offset val at m * 8 <= offset, store this as the best so far and move right
			if offset val at m * 8 > offset, move left
	**/
	lo := 0
	hi := entries-1
	closestOffset := -1 // we want the max offset that is closest to target offset (relative, like in the index)
	pos := 0 // byte position of closestOffset in the log file
	targetOffsetRelative := offset - targetSegment.baseOffset

	for lo <= hi {
		m := (lo + hi) / 2
		idxRecord := targetSegment.indexMm[m*indexEntrySize : (m+1)*indexEntrySize]
		offsetVal := int(binary.BigEndian.Uint32(idxRecord[:4]))

		if offsetVal <= targetOffsetRelative {
			closestOffset = offsetVal
			pos = int(binary.BigEndian.Uint32(idxRecord[4:]))
			lo = m + 1
		} else {
			hi = m - 1
		}
	}

	if closestOffset == -1 { //didnt find it in the index
		return nil, fmt.Errorf("invalid index %s: no entry at or before offset %d", targetSegment.index.Name(), offset)
	}

	// go to the closest record in the log file, iterate until we reached the right offset
	for {
		data, err := readSegmentRecord(pos, targetSegment.log)
		if err != nil {
			return nil, err
		}

		if closestOffset == targetOffsetRelative {
			return data, nil
		}

		closestOffset++
		pos += headerSize + len(data)
	}
}


func main(){
	l, err := Open(".", Config{MaxPayloadBytes: 5, MaxSegmentBytes: 13, MaxLogBytes: 1024, IndexIntervalBytes: 4000})
	if err != nil {
		fmt.Println("error opening log:", err)
		os.Exit(1)
	}
	defer l.Close()

	// strs := []string{"test1", "test2", "test3"}
	// strs := []string{"test4", "test5", "test6"}
	// strs := []string{"test7", "test8", "test9"}

	// for i := range strs {
	// 	offset, err := l.Append([]byte(strs[i]))
	// 	if err != nil {
	// 		fmt.Println("err ", err)
	// 	} else {
	// 		fmt.Printf("wrote offset %d\n", offset)
	// 	}
	// }

	for offset := range 9 {
		res, err := l.Read(offset)
		if err != nil {
			fmt.Printf("error reading offset %d: %v\n", offset, err)
		} else {
			fmt.Printf("read ts: %s\n", res)
		}
	}
}

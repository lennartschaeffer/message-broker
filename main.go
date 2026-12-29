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
	return nil
}

type Segment struct {
	baseOffset int
	log *os.File
	index *os.File
	// memory mapped index. for the active segment it's preallocated and writable, so only the
	// first cnt entries are real. never reslice it, Munmap needs the exact slice Mmap returned
	indexMm []byte
	size int // bytes in the log file, so also the position of the next record
	cnt int // number of records in segment
}

type Log struct{
	dir string
	cfg Config
	segments []*Segment
}

var errOffsetNotFound = errors.New("offset not found")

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

// flushes the index, cuts off the unused preallocated space, and maps it again as read-only.
// unmaps before truncating, since touching mapped pages past the end of the file crashes with SIGBUS
func (s *Segment) seal() error {
	if err := unix.Msync(s.indexMm, unix.MS_SYNC); err != nil { return err }
	if err := s.unmapIndex(); err != nil { return err }

	size := s.cnt * indexEntrySize
	if err := s.index.Truncate(int64(size)); err != nil { return err }
	if err := s.index.Sync(); err != nil { return err } // persists the new size

	var err error
	s.indexMm, err = mmapIndex(s.index, size, unix.PROT_READ)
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
	return active.baseOffset + active.cnt
}

// maps a segment's index. a sealed index is mapped as it is, the active one still has to grow,
// so its file is extended to the largest size it can reach
func (l *Log) openIndexMm(index *os.File, active bool) ([]byte, error) {
	info, err := index.Stat()
	if err != nil { return nil, err }
	size := int(info.Size())
	if !active { return mmapIndex(index, size, unix.PROT_READ) }

	// the smallest record is just a header, so this is the most entries a segment can have.
	// max() in case MaxSegmentBytes was lowered since the index was written
	size = max(size, l.cfg.MaxSegmentBytes / headerSize * indexEntrySize)
	if err := index.Truncate(int64(size)); err != nil { return nil, err }
	return mmapIndex(index, size, unix.PROT_READ | unix.PROT_WRITE)
}

// opens a segment's log and index, creating them if they don't exist, caller sets cnt.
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
	return &Segment{baseOffset: baseOffset, log: log, index: index, size: int(info.Size()), indexMm: indexMm}, nil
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
		if err := l.rebuildIndex(baseOffset, bytePositions); err != nil { return nil, err }
	}

	// check last segment for any corrupt data, and truncate it
	lastPath := l.segmentPath(baseOffsets[last])
	bytePositions, validBytes, size, err := scanSegment(lastPath)
	if err != nil { return nil, err }
	if validBytes != size {
		if err := os.Truncate(lastPath, int64(validBytes)); err != nil { return nil, err }
	}
	if err := l.rebuildIndex(baseOffsets[last], bytePositions); err != nil { return nil, err }

	// all indexes are in place now, so the files can be opened
	for i, baseOffset := range baseOffsets {
		seg, err := l.openSegment(baseOffset, i == last)
		if err != nil {
			l.Close()
			return nil, err
		}
		if i == last {
			seg.cnt = len(bytePositions)
		} else {
			seg.cnt = baseOffsets[i+1] - baseOffset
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

// writes the index to a temp file and renames it into place, so a crash
// never leaves a partial file at the real index path
func (l *Log) rebuildIndex(baseOffset int, bytePositions []int) (error) {
	var records []byte
	for i, bytePosition := range bytePositions {
		records = binary.BigEndian.AppendUint32(records, uint32(baseOffset+i))
		records = binary.BigEndian.AppendUint32(records, uint32(bytePosition))
	}

	// fixed name, so a temp file left by a crash gets overwritten by the next rebuild
	indexPath := l.indexPath(baseOffset)
	tmpPath := indexPath + ".tmp"
	if err := writeAndSync(tmpPath, records); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, indexPath); err != nil {
		os.Remove(tmpPath)
		return err
	}

	// the rename itself is only durable once the directory is synced
	return syncPath(l.indexDir())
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

// adds a record to the end of the log and returns its offset
func (l *Log) Append(b [] byte) (int, error) {
	// get the length of the bytes to store as 4 byte length
	n := len(b)
	if n > l.cfg.MaxPayloadBytes {
		return 0, errors.New("data exceeds maximum byte size")
	}
	length := make([] byte, 4)
	binary.BigEndian.PutUint32(length, uint32(n))

	// payload will be the actual bytes themselves
	payload := b

	// calculate crc checksum on the length + payload
	combined := slices.Concat(length, payload)
	checksum := crc32.ChecksumIEEE(combined)
	checksumBytes := make([] byte, 4)
	binary.BigEndian.PutUint32(checksumBytes, checksum)

	// create frame in the shape [crc checksum] [length] [payload]
	frame := slices.Concat(checksumBytes, length, payload)

	offset := l.nextOffset()
	seg := l.activeSegment()

	// if this record will exceeds the max limit of the segment, make a new one and add it there
	if len(frame) + seg.size > l.cfg.MaxSegmentBytes {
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
		for _, seg := range l.segments { totalSize += seg.size }
		for len(l.segments) > 1 && totalSize - l.segments[0].size >= l.cfg.MaxLogBytes {
			firstLog := l.segments[0]
			totalSize -= firstLog.size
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

	// add current offset's byte position to the index, only sync on a roll since indexes can be rebuilt
	offsetBytes := make([] byte, 4)
	bytePosition := make([] byte, 4)
	binary.BigEndian.PutUint32(offsetBytes, uint32(offset))
	binary.BigEndian.PutUint32(bytePosition, uint32(seg.size))
	idxRecord := slices.Concat(offsetBytes, bytePosition)

	// since the index is mmapped, we need to write to the mmap, not the file
	copy(seg.indexMm[seg.cnt*indexEntrySize:], idxRecord)

	seg.cnt++
	seg.size += len(frame)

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

	// the active index is preallocated, so cnt says how many entries are real.
	// a sealed index can have fewer than cnt if it's damaged, the scan below makes up for that
	entries := min(targetSegment.cnt, len(targetSegment.indexMm) / indexEntrySize)

	/**
		binary search the index for the largest offset that is <= the target offset

		while lo <= hi
			calc m
			if offset val at m * 8 <= offset, store this as the best so far and move right
			if offset val at m * 8 > offset, move left
	**/
	lo := 0
	hi := entries-1
	closestOffset := -1 // we want the max offset that is closest to target offset
	pos := 0 // byte position of closestOffset in the log file

	for lo <= hi {
		m := (lo + hi) / 2

		idxRecord := targetSegment.indexMm[m*indexEntrySize : (m+1)*indexEntrySize]

		offsetVal := int(binary.BigEndian.Uint32(idxRecord[:4]))
		if offsetVal <= offset {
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

		if closestOffset == offset {
			return data, nil
		}

		closestOffset++
		pos += headerSize + len(data)
	}
}


func main(){
	l, err := Open(".", Config{MaxPayloadBytes: 5, MaxSegmentBytes: 13, MaxLogBytes: 1024})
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

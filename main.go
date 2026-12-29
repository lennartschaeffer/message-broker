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
)

var MAX_PAYLOAD_SIZE int = 5
var MAX_SEGMENT_SIZE int = 13
var latestOffset int = 0
var nextBytePos int = 0
const segmentDir = "segments"
const indexDir = "indexes"

type Segment struct {
	segmentPath string
	indexPath string
	baseOffset int
	log *os.File
	index *os.File
}

type Log struct{
	segments []Segment
}

var lg Log

// opens the segment's log and index, creating them if they don't exist.
// call this after any rebuildIndex, since its rename would leave an open handle on the old index file
func (s *Segment) open() error {
	flags := os.O_RDWR | os.O_APPEND | os.O_CREATE
	log, err := os.OpenFile(s.segmentPath, flags, 0644)
	if err != nil {
		return err
	}
	index, err := os.OpenFile(s.indexPath, flags, 0644)
	if err != nil {
		log.Close()
		return err
	}
	s.log, s.index = log, index
	return nil
}

func (s *Segment) Close() error {
	return errors.Join(s.log.Close(), s.index.Close())
}

// closes every segment's files, the log can't be used afterwards
func (l *Log) Close() error {
	var errs []error
	for i := range l.segments {
		errs = append(errs, l.segments[i].Close())
	}
	return errors.Join(errs...)
}

// helper to build new segment based on baseOffset
func newSegment(baseOffset int) Segment {
	segmentPath := filepath.Join(segmentDir, fmt.Sprintf("%020d.log", baseOffset))
	return Segment{baseOffset: baseOffset, segmentPath: segmentPath, indexPath: indexPathFor(segmentPath)}
}

// helper to get index path for a segment
func indexPathFor(segmentPath string) string {
	base := strings.TrimSuffix(filepath.Base(segmentPath), ".log")
	return filepath.Join(indexDir, base+".index")
}

func StartUp() (error) {
	// load segments into the log struct
	segmentEntries, err := os.ReadDir(segmentDir)
	if errors.Is(err, os.ErrNotExist) {return nil}
	if err != nil { return err }

	// the index dir may be missing entirely, indexes get rebuilt into it below
	if err := os.MkdirAll(indexDir, 0755); err != nil { return err }

	for _, entry := range segmentEntries {
		baseOffset, err := strconv.Atoi(strings.TrimSuffix(entry.Name(), ".log"))
		if err != nil {
			return errors.New("couldnt convert segment name to int")
		}
		sPath := filepath.Join(segmentDir, entry.Name())
		lg.segments = append(lg.segments, Segment{baseOffset: baseOffset, segmentPath: sPath, indexPath: indexPathFor(sPath)})
	}

	if len(lg.segments) == 0 {
		return nil
	}

	// rebuild missing indexes. the last segment is skipped, its index is always rebuilt below
	for _, seg := range lg.segments[:len(lg.segments)-1] {
		_, err := os.Stat(seg.indexPath)
		if err == nil { continue }
		if !errors.Is(err, os.ErrNotExist) { return err }

		bytePositions, validBytes, size, err := scanSegment(seg.segmentPath)
		if err != nil { return err }
		// only the last segment can have a torn write, so dont truncate here
		if validBytes != size {
			return fmt.Errorf("corrupt record in %s at byte %d", seg.segmentPath, validBytes)
		}
		if err := rebuildIndex(seg, bytePositions); err != nil { return err }
	}

	// check last segment for any corrupt data, and truncate it
	lastSegment := lg.segments[len(lg.segments)-1]
	bytePositions, byteOffset, size, err := scanSegment(lastSegment.segmentPath)
	if err != nil { return err }
	if byteOffset != size {
		if err := os.Truncate(lastSegment.segmentPath, int64(byteOffset)); err != nil {
			return err
		}
	}

	if err := rebuildIndex(lastSegment, bytePositions); err != nil { return err }

	// all indexes are in place now, so the files can be opened
	for i := range lg.segments {
		if err := lg.segments[i].open(); err != nil {
			lg.Close()
			return err
		}
	}

	latestOffset = lastSegment.baseOffset + len(bytePositions)
	nextBytePos = byteOffset

	return nil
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
		validBytes += 8 + len(data)
	}

	return bytePositions, validBytes, size, nil
}

// writes the index to a temp file and renames it into place, so a crash
// never leaves a partial file at the real index path
func rebuildIndex(segment Segment, bytePositions []int) (error) {
	var records []byte
	for i, bytePosition := range bytePositions {
		records = binary.BigEndian.AppendUint32(records, uint32(segment.baseOffset+i))
		records = binary.BigEndian.AppendUint32(records, uint32(bytePosition))
	}

	// fixed name, so a temp file left by a crash gets overwritten by the next rebuild
	tmpPath := segment.indexPath + ".tmp"
	if err := writeAndSync(tmpPath, records); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, segment.indexPath); err != nil {
		os.Remove(tmpPath)
		return err
	}

	// the rename itself is only durable once the directory is synced
	return syncPath(filepath.Dir(segment.indexPath))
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

// reads a segment record at byteOffset, checks and validates CRC, checks payload size, returns the data.
// returns errCorrupt if the record is invalid, any other error means the read itself failed
func readSegmentRecord(byteOffset int, segmentFp *os.File) ([]byte, error) {
	// has its own cursor and uses ReadAt, so concurrent reads of the same file don't interfere
	record := io.NewSectionReader(segmentFp, int64(byteOffset), int64(8 + MAX_PAYLOAD_SIZE))

	storedCrc := make([] byte, 4)
	if err := readFullRecord(record, storedCrc); err != nil {
		return nil, err
	}
	length := make([] byte, 4)
	if err := readFullRecord(record, length); err != nil {
		return nil, err
	}

	n := binary.BigEndian.Uint32(length)
	if n > uint32(MAX_PAYLOAD_SIZE) {
		return nil, fmt.Errorf("%w: payload exceeds max size", errCorrupt)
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

func Append(b [] byte) (error, int) {
	// get the length of the bytes to store as 4 byte length 
	n := len(b)
	if n > MAX_PAYLOAD_SIZE {
		e := errors.New("data exceeds maximum byte size.")
		return e, 0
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
	
	// find latest log
	latestSegmentNum := len(lg.segments)-1
	if latestSegmentNum < 0 { //no segments yet
		segDirErr := os.MkdirAll(segmentDir, 0755)
		if segDirErr != nil {return segDirErr, 0}
		
		idxDirErr := os.MkdirAll(indexDir, 0755)
		if idxDirErr != nil {return idxDirErr, 0}

		first := newSegment(latestOffset)
		if err := first.open(); err != nil {
			return err, 0
		}
		lg.segments = append(lg.segments, first)
		latestSegmentNum = 0
	}

	seg := lg.segments[latestSegmentNum]

	// if this record will exceeds the max limit of the segment, make a new one and add it there
	if len(frame) + nextBytePos > MAX_SEGMENT_SIZE {
		if err := seg.index.Sync(); err != nil { // rolling over so we fsync the previous index
			return err, 0
		}
		next := newSegment(latestOffset)
		if err := next.open(); err != nil {
			return err, 0
		}
		lg.segments = append(lg.segments, next)
		nextBytePos = 0
		seg = next
	}

	// write and sync each segment record
	if _, err := seg.log.Write(frame); err != nil {
		return err, 0
	}
	if err := seg.log.Sync(); err != nil {
		return err, 0
	}

	// first record in this segment, so the file was just created: persist its name too
	if nextBytePos == 0 {
		if err := syncPath(segmentDir); err != nil {
			return err, 0
		}
	}

	// add current offset's byte position to the index, only sync on a roll since indexes can be rebuilt
	offsetBytes := make([] byte, 4)
	bytePosition := make([] byte, 4)
	binary.BigEndian.PutUint32(offsetBytes, uint32(latestOffset))
	binary.BigEndian.PutUint32(bytePosition, uint32(nextBytePos))
	idxRecord := slices.Concat(offsetBytes, bytePosition)

	if _, err := seg.index.Write(idxRecord); err != nil {
		fmt.Println("error adding offset to index")
		return err, 0
	}

	latestOffset++
	nextBytePos += (8 + n)

	return nil, n
}

func ReadWithIndex(offset int) ([]byte) {
	/**
		while l <= r
			calc m
			if offset val at m * 8 < offset, store this as the best so far and move right
			if offset val at m * 8 > offset, move left
			if its equal we return that byte offset

		return the best so far
	**/
	if offset >= latestOffset {
		return nil
	}

	// the target segment will be the last segment where the base offset is <= offset
	targetSegment := Segment{}
	for i := range lg.segments {	
		seg := lg.segments[i]
		if seg.baseOffset <= offset {
			targetSegment = seg
		}
	}

	if targetSegment.log == nil || targetSegment.index == nil {
		return nil
	}

	info, err := targetSegment.index.Stat()
	if err != nil {
		return nil
	}
	sz := info.Size()
	if sz % 8 != 0 {
		fmt.Println("error reading from index, invalid records != 8 bytes exist.")
		return nil
	}
	n := sz / 8
	l := 0
	r := int(n)-1
	
	closestOffset := -1 // we want the max offset that is closest to target offset
	var res []byte = nil

	for l <= r {
		m := (l + r) / 2

		idxRecord := make([]byte, 8)
		if _, err := targetSegment.index.ReadAt(idxRecord, int64(m * 8)); err != nil {
			return nil
		}
		offsetBytes := idxRecord[:4]
		bytePositionBytes := idxRecord[4:]

		offsetVal := int(binary.BigEndian.Uint32(offsetBytes))
		if offsetVal <= offset {
			if offsetVal > closestOffset {
				closestOffset = offsetVal
				res = bytePositionBytes
			}
			l = m + 1
		} else if offsetVal > offset {
			r = m - 1
		} else {
			res = bytePositionBytes
			break
		}
	}

	if closestOffset == -1 { //didnt find it in the index	
		return nil
	}

	// go to the log file at bytePositionBytes, iterate until we reached the right offset
	pos := int(binary.BigEndian.Uint32(res))

	for closestOffset <= offset {
		data, err := readSegmentRecord(pos, targetSegment.log)
		if err != nil {
			return nil
		}

		if closestOffset == offset {
			return data
		}

		closestOffset++
		pos += 8 + len(data)
	}

	return nil
}


func main(){
	StartUp()
	defer lg.Close()
	// strs := []string{"test1", "test2", "test3"}
	// strs := []string{"test4", "test5", "test6"}
	// strs := []string{"test7", "test8", "test9"}

	// for i := range strs {
	// 	b := []byte(strs[i])
	// 	err, n := Append(b)
	// 	if err != nil {
	// 		fmt.Println("err ", err)
	// 	} else {
	// 		fmt.Printf("wrote %d bytes\n", n)
	// 	}
	// }

	for i := range 9 {
		offset := i
		res := ReadWithIndex(offset)
		if res == nil {
			fmt.Println("error reading bytes")
		} else {
			fmt.Printf("read ts: %s\n", res)
		}
	}
}
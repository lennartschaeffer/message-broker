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
}

type Log struct{
	segments []Segment
}

var lg Log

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

// TODO: store open file handle in segment struct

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

	latestOffset = lastSegment.baseOffset + len(bytePositions)
	nextBytePos = byteOffset

	return nil
}

// reads records from the start of a segment until the end or the first invalid record.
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
		if err != nil {
			break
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

// reads a segment record at byteOffset, checks and validates CRC, checks payload size, returns the data
func readSegmentRecord(byteOffset int, segmentFp *os.File) ([]byte, error) {
	if _, err := segmentFp.Seek(int64(byteOffset), io.SeekStart); err != nil {
		return nil, err
	}

	storedCrc := make([] byte, 4)
	_, crcErr := io.ReadFull(segmentFp, storedCrc)
	length := make([] byte, 4)
	_, lengthErr := io.ReadFull(segmentFp, length)

	if crcErr != nil || lengthErr != nil {
		return nil, errors.New("error reading crc or length")
	}

	n := binary.BigEndian.Uint32(length)
	if n > uint32(MAX_PAYLOAD_SIZE) {
		return nil, errors.New("payload exceeds max size")
	}

	data := make([] byte, int(n))
	_, dataErr := io.ReadFull(segmentFp, data)
	if dataErr != nil {
		return nil, errors.New("error reading data")
	}
	
	combined := slices.Concat(length, data)
	checksum := crc32.ChecksumIEEE(combined)
	recomputedCrc := make([] byte, 4)
	binary.BigEndian.PutUint32(recomputedCrc, checksum)

	if !slices.Equal(storedCrc, recomputedCrc) {
		return nil, errors.New("error, recomputed crc does not match")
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

		lg.segments = append(lg.segments, newSegment(latestOffset))
		latestSegmentNum = 0
	}

	segmentPath := lg.segments[latestSegmentNum].segmentPath
	indexPath := lg.segments[latestSegmentNum].indexPath

	// if this record will exceeds the max limit of the segment, make a new one and add it there
	if len(frame) + nextBytePos > MAX_SEGMENT_SIZE {
		if err := syncPath(indexPath); err != nil { // rolling over so we fsync the previous index
			return err, 0
		}
		seg := newSegment(latestOffset)
		lg.segments = append(lg.segments, seg)
		nextBytePos = 0
		segmentPath = seg.segmentPath
		indexPath = seg.indexPath
	}

	segFd, err := os.OpenFile(segmentPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err, 0
	}
	defer segFd.Close()

	// write and sync each segment record
	if _, err := segFd.Write(frame); err != nil {
		return err, 0
	}
	if err := segFd.Sync(); err != nil {
		return err, 0
	}

	// first record in this segment, so the file was just created: persist its name too
	if nextBytePos == 0 {
		if err := syncPath(segmentDir); err != nil {
			return err, 0
		}
	}

	// add current offset's byte position to the index, only sync on a roll since indexes can be rebuilt
	idxFile, err := os.OpenFile(indexPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err, 0
	}

	offsetBytes := make([] byte, 4)
	bytePosition := make([] byte, 4)
	binary.BigEndian.PutUint32(offsetBytes, uint32(latestOffset))
	binary.BigEndian.PutUint32(bytePosition, uint32(nextBytePos))
	idxRecord := slices.Concat(offsetBytes, bytePosition)

	if _, err := idxFile.Write(idxRecord); err != nil {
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

	if targetSegment.indexPath == "" || targetSegment.segmentPath == "" {
		return nil
	}

	info, err := os.Stat(targetSegment.indexPath)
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

	idxFile, err := os.Open(targetSegment.indexPath)
	if err != nil {
		return nil
	}

	for l <= r {
		m := (l + r) / 2
		seekByte := m * 8
		_, err := idxFile.Seek(int64(seekByte), io.SeekStart)
		if err != nil {
			return nil
		}

		offsetBytes := make([]byte,4)
		bytePositionBytes := make([]byte,4)

		_, offsetBytesErr := idxFile.Read(offsetBytes)
		if offsetBytesErr != nil {
			return nil
		}

		_, bytePosErr := idxFile.Read(bytePositionBytes)
		if bytePosErr != nil {
			return nil
		}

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

	segmentPath := targetSegment.segmentPath
	// go to the log file at bytePositionBytes, iterate until we reached the right offset
	segFd, segmentFileErr := os.Open(segmentPath)
	if segmentFileErr != nil {
		return nil
	}

	pos := int(binary.BigEndian.Uint32(res))

	if _, seekErr := segFd.Seek(int64(pos), io.SeekStart); seekErr != nil {
		return nil
	}

	for closestOffset <= offset {
		data, err := readSegmentRecord(pos, segFd)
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
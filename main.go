package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"strconv"
)

var MAX_PAYLOAD_SIZE int = 5
var MAX_SEGMENT_SIZE int = 13
var latestOffset int = 0
var nextBytePos int = 0

type Segment struct {
	segmentPath string
	indexPath string
	baseOffset int
}

type Log struct{
	segments []Segment
}

var lg Log


// TODO: store open file handle in segment struct

func TruncateLog(byteOffset int, segmentPath string, indexPath string) (error){
	err := os.Truncate(segmentPath, int64(byteOffset))
	if err != nil {
		return err
	}
	//truncate index
	idxFp, err := os.Open(indexPath)
	
	if err!= nil {
		return err
	}

	targetByteOffsetBytes := make([] byte, 4)
	binary.BigEndian.PutUint32(targetByteOffsetBytes, uint32(byteOffset))

	indexByteOffset := 0

	for {
		offsetBytes := make([] byte, 4)
		byteOffsetBytes := make([] byte, 4)
		if _, err := io.ReadFull(idxFp, offsetBytes); err != nil {
			return err 
		}
		if _, err := io.ReadFull(idxFp, byteOffsetBytes); err != nil {
			return err 
		}

		if slices.Compare(byteOffsetBytes, targetByteOffsetBytes) == 0 {
			fmt.Println("truncating index at byte ", indexByteOffset)
			err := os.Truncate(indexPath, int64(indexByteOffset))
			if err != nil {
				return err
			}
			break
		}
		indexByteOffset += 8
	}

	return nil
}

func StartUp() (error) {
	// load segments into the log struct
	segments := 0
	for {
		segmentPath := "segment"+strconv.Itoa(segments)+".log"
		indexPath := "idx"+strconv.Itoa(segments)+".index"
		_, err := os.Stat(segmentPath)
		_, idxErr := os.Stat(indexPath)
		
		if errors.Is(err, os.ErrNotExist) {
			if !errors.Is(idxErr, os.ErrNotExist) {
				return errors.New("found idx file but no corresponding segment")
			} else {
				break
			}
		}

		if errors.Is(idxErr, os.ErrNotExist) {
			return errors.New("idx file not found for segment.")
		} 

		//base offset should be first 4 bytes of the index file
		idxFp, idxFileErr := os.Open(indexPath)
		if idxFileErr != nil {
			return idxFileErr
		}
		baseOffsetBytes := make([]byte, 4)
		if _, readErr := io.ReadFull(idxFp, baseOffsetBytes); readErr != nil {
			return readErr
		}
		baseOffset := int(binary.BigEndian.Uint32(baseOffsetBytes)) //this will be the first offset in the corresponding index
		lg.segments = append(lg.segments, Segment{segmentPath: segmentPath, baseOffset: baseOffset, indexPath: indexPath})
		segments++
	}

	if segments == 0 {
		return nil
	}

	// check crc's in last segment for any corrupt data
	lastSegment := lg.segments[len(lg.segments)-1]
	lastSegmentInfo, err := os.Stat(lastSegment.segmentPath)
	if err != nil {
		return err
	}
	lastSegmentSize := int(lastSegmentInfo.Size())
	lastSegmentFp, err := os.Open(lastSegment.segmentPath)
	if err != nil {
		return err
	}

	lastIndexInfo, err := os.Stat(lastSegment.indexPath)
	if err != nil {
		return err
	}
	lastIndexSize := int(lastIndexInfo.Size())

	byteOffset := 0
	validCnt := 0 // valid record count, baseOffset + validCnt determines the offset

	for byteOffset < lastSegmentSize {
		storedCrc := make([] byte, 4)
		_, crcErr := io.ReadFull(lastSegmentFp, storedCrc)
		length := make([] byte, 4)
		_, lengthErr := io.ReadFull(lastSegmentFp, length)
		n := binary.BigEndian.Uint32(length)
		if n > uint32(MAX_PAYLOAD_SIZE) {
			return errors.New("payload exceeds max size")
		}
		data := make([] byte, int(n))
		_, dataErr := io.ReadFull(lastSegmentFp, data)

		if crcErr != nil || lengthErr != nil || dataErr != nil {
			fmt.Println("bytes do not match specified length, truncating at byte offset: ", byteOffset)
			err := os.Truncate(lastSegment.segmentPath, int64(byteOffset))
			if err != nil {
				return err
			}
			break
		}
		
		combined := slices.Concat(length, data)
		checksum := crc32.ChecksumIEEE(combined)
		recomputedCrc := make([] byte, 4)
		binary.BigEndian.PutUint32(recomputedCrc, checksum)

		if !slices.Equal(storedCrc, recomputedCrc) {
			// if we find a corrupt record, we have to delete it along with everything that came after
			fmt.Println("crc does not match. truncating at byte offset: ", byteOffset)
			err := os.Truncate(lastSegment.segmentPath, int64(byteOffset))
			if err != nil {
				return err
			}
			break
		}

		byteOffset += 8 + int(n)
		validCnt++
	}

	rebuildIndex(lastSegment, validCnt)

	latestOffset = lastSegment.baseOffset + (lastIndexSize / 8)
	nextBytePos = byteOffset

	return nil
}

func rebuildIndex(lastSegment Segment, validCnt int) (error) {
	indexFp, err := os.Create(lastSegment.indexPath) // create truncates the index file
	if err != nil {
		return nil
	}
	defer indexFp.Close()
	// validCnt times we have to recreate the records

	return nil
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
		newSegmentPath := "segment" + strconv.Itoa(0) + ".log"
		newIndexPath := "idx" + strconv.Itoa(0) + ".index"
		lg.segments = append(lg.segments, Segment{baseOffset: latestOffset, segmentPath: newSegmentPath, indexPath: newIndexPath})
		latestSegmentNum = 0
	}

	segmentPath := lg.segments[latestSegmentNum].segmentPath
	indexPath := lg.segments[latestSegmentNum].indexPath

	// if this record will exceeds the max limit of the segment, make a new one and add it there
	if len(frame) + nextBytePos > MAX_SEGMENT_SIZE {
		numSegments := len(lg.segments)
		newSegmentPath := "segment" + strconv.Itoa(numSegments) + ".log"
		newIndexPath := "idx" + strconv.Itoa(numSegments) + ".index"
		lg.segments = append(lg.segments, Segment{baseOffset: latestOffset, segmentPath: newSegmentPath, indexPath: newIndexPath})
		nextBytePos = 0
		segmentPath = newSegmentPath
		indexPath = newIndexPath
	}

	// store frame in the log
	file, err := os.OpenFile(segmentPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err, 0
	}

	if _, err := file.Write(frame); err != nil {
		file.Close()
		return err, 0
	}

	if err := file.Close(); err != nil {
		return err, 0
	}

	// add current offset's byte position to the index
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

	// to find the right index, we read the base offset and the size of the index file (N). if baseOffset <= offset <= baseOffset + N/8 then this is the correct index file
	// 3 -> 24 bytes, so offset 3 i.e. 24/8 doesnt exist in this one
	targetSegment := Segment{}
	for i := range lg.segments {	
		info, err := os.Stat(lg.segments[i].indexPath)
		if err != nil {
			return nil
		}
		N := int(info.Size())
		if N % 8 != 0 {
			fmt.Println("error, index not divisible by 8")
			return nil
		}
		baseOffsetBytes := make([]byte, 4)
		idxFd, err := os.Open(lg.segments[i].indexPath)
		if err != nil {
			return nil
		}
		if _, err := io.ReadFull(idxFd, baseOffsetBytes); err != nil {
			return nil
		}
		baseOffset := int(binary.BigEndian.Uint32(baseOffsetBytes))
		
		maxOffset := baseOffset + (N / 8) - 1 // -1 because offsets are 0 indexed
		if baseOffset <= offset && offset <= maxOffset {
			targetSegment = lg.segments[i]
			break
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

	if _, seekErr := segFd.Seek(int64(binary.BigEndian.Uint32(res)), io.SeekStart); seekErr != nil {
		return nil
	}

	for closestOffset <= offset {
		crc := make([] byte, 4)
		if _, err := io.ReadFull(segFd, crc); err != nil {
			fmt.Println("error reading crc")
			return nil
		}
		// later we can maybe recompute the crc here to check for a torn write
		length := make([] byte, 4)
		if _, err := io.ReadFull(segFd, length); err != nil {
			fmt.Println("error reading length")
			return nil
		}
		// TODO: later we can maybe recompute the crc here to check for a torn write
		// read n bytes
		n := binary.BigEndian.Uint32(length)
		data := make([] byte, int(n))
		if _, err := io.ReadFull(segFd, data); err != nil {
			fmt.Println("error reading data")
			return nil
		}

		if closestOffset == offset {
			return data
		}

		closestOffset++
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
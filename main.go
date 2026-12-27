package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
)

var MAX_BYTE_SIZE int = 1024
var SEGMENT_PATH string = "segment.log"
var INDEX_PATH string = "idx.index"
var latestOffset int = 0
var latestBytePos int = 0

func Append(b [] byte) (error, int) {
	// get the length of the bytes to store as 4 byte length 
	n := len(b)
	if n > MAX_BYTE_SIZE {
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
	
	// store frame in the log
	file, err := os.OpenFile(SEGMENT_PATH, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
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
	idxFile, err := os.OpenFile(INDEX_PATH, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err, 0
	}

	offsetBytes := make([] byte, 4)
	bytePosition := make([] byte, 4)
	binary.BigEndian.PutUint32(offsetBytes, uint32(latestOffset))
	binary.BigEndian.PutUint32(bytePosition, uint32(latestBytePos))
	idxRecord := slices.Concat(offsetBytes, bytePosition)

	if _, err := idxFile.Write(idxRecord); err != nil {
		fmt.Println("error adding offset to index")
		return err, 0
	}

	latestOffset++
	latestBytePos += (8 + n)

	return nil, n
}

func ReadNoIndex(offset int) ([] byte) {

	if offset > latestOffset {
		fmt.Println("specified offset exceeds max offset")
		return nil
	}

	// current offset starts at 0, keep reading bytes until we find the record at the specified offset
	currOffset := 0
	file, err := os.Open(SEGMENT_PATH)
	if err != nil {
		fmt.Println("error opening segment file")
		return nil
	}

	for currOffset != offset+1 {
		// 4 byte crc, 4 byte length specifying n, n bytes
		crc := make([] byte, 4)
		if _, err := file.Read(crc); err != nil {
			fmt.Println("error reading crc")
			return nil
		}
		// later we can maybe recompute the crc here to check for a torn write
		length := make([] byte, 4)
		if _, err := file.Read(length); err != nil {
			fmt.Println("error reading length")
			return nil
		}
		// TODO: later we can maybe recompute the crc here to check for a torn write
		// read n bytes
		n := binary.BigEndian.Uint32(length)
		data := make([] byte, int(n))
		if _, err := file.Read(data); err != nil {
			fmt.Println("error reading data")
			return nil
		}

		if currOffset == offset {
			fmt.Println("here")
			return data
		}

		currOffset++
	}

	return nil
}

func ReadWithIndex(offset int) ([]byte) {
	// binary search the index file
	// filesize = B bytes, then number of records is B / 8
	/**
		while l <= r
			calc m
			if offset val at m * 8 < offset, store this as the best so far and move right
			if offset val at m * 8 > offset, move left
			if its equal we return that byte offset

		return the best so far
	**/
	info, err := os.Stat(INDEX_PATH)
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
	r := int(n)
	
	closestOffset := -1 // we want the max offset that is closest to target offset
	var res []byte = nil

	idxFile, err := os.Open(INDEX_PATH)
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
		if errors.Is(offsetBytesErr, io.EOF) {
			break // dont want to return in this case, just means we finsihed our binary search
		} else if offsetBytesErr != nil {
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

	// go to the log file at bytePositionBytes, iterate until we reached the right offset
	segFd, segmentFileErr := os.Open(SEGMENT_PATH)
	if segmentFileErr != nil {
		return nil
	}

	if _, seekErr := segFd.Seek(int64(binary.BigEndian.Uint32(res)), io.SeekStart); seekErr != nil {
		return nil
	}

	for closestOffset <= offset {
		crc := make([] byte, 4)
		if _, err := segFd.Read(crc); err != nil {
			fmt.Println("error reading crc")
			return nil
		}
		// later we can maybe recompute the crc here to check for a torn write
		length := make([] byte, 4)
		if _, err := segFd.Read(length); err != nil {
			fmt.Println("error reading length")
			return nil
		}
		// TODO: later we can maybe recompute the crc here to check for a torn write
		// read n bytes
		n := binary.BigEndian.Uint32(length)
		data := make([] byte, int(n))
		if _, err := segFd.Read(data); err != nil {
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
	os.Remove(SEGMENT_PATH)
	os.Remove(INDEX_PATH)
	strs := []string{"test1", "test2", "test3"}

	for i := range strs {
		b := []byte(strs[i])
		err, n := Append(b)
		if err != nil {
			fmt.Println("err ", err)
		} else {
			fmt.Printf("wrote %d bytes\n", n)
		}
	}

	for i := range strs {
		offset := i
		res := ReadWithIndex(offset)
		if res == nil {
			fmt.Println("error reading bytes")
		} else {
			fmt.Printf("read ts: %s\n", res)
		}
	}
}
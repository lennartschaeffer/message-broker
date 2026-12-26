package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"slices"
)

var MAX_BYTE_SIZE int = 1024
var SEGMENT_PATH string = "segment.log"
var latestOffset int = 0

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

	latestOffset++

	return nil, n
}

func Read(offset int) ([] byte) {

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


func main(){
	testStr := "mi bombclaat"
	b := []byte(testStr)
	err, n := Append(b)
	if err != nil {
		fmt.Println("Fah ", err)
	} else {
		fmt.Printf("wrote %d bytes\n", n)
	}
	offset := 0
	res := Read(offset)
	if res == nil {
		fmt.Println("error reading bytes fahhh")
	} else {
		fmt.Printf("read ts: %s\n", res)
	}
}
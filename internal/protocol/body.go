package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// the frame was read fine but its body doesn't have the right length. next frame is unaffected
var ErrInvalidBody = errors.New("invalid body")

/*
	fetch req: [offset u64] [maxBytes u32]
	fetch res: [baseOffset u64] [highWatermakr u64] records
	prod req: records
	prod res: [baseOffset u64]
*/
const (
	produceResponseBytes     = 8     
	fetchRequestBytes        = 8 + 4 
	fetchResponseHeaderBytes = 8 + 8
)

// the most record bytes that fit in one fetch response
const MaxFetchRecordBytes = MaxFrameBytes - responseHeaderBytes - fetchResponseHeaderBytes

type ProduceResponse struct {
	BaseOffset uint64 
}

type FetchRequest struct {
	Offset   uint64
	MaxBytes uint32
}

type FetchResponse struct {
	BaseOffset    uint64 
	HighWatermark uint64 // next offset to be written
	Records       []byte
}

func (p ProduceResponse) Encode() []byte {
	return binary.BigEndian.AppendUint64(nil, p.BaseOffset)
}

func DecodeProduceResponse(body []byte) (ProduceResponse, error) {
	if len(body) != produceResponseBytes {
		return ProduceResponse{}, fmt.Errorf("%w: produce response is %d bytes, want %d", ErrInvalidBody, len(body), produceResponseBytes)
	}
	return ProduceResponse{BaseOffset: binary.BigEndian.Uint64(body)}, nil
}

func (f FetchRequest) Encode() []byte {
	body := make([]byte, 0, fetchRequestBytes)
	body = binary.BigEndian.AppendUint64(body, f.Offset)
	return binary.BigEndian.AppendUint32(body, f.MaxBytes)
}

func DecodeFetchRequest(body []byte) (FetchRequest, error) {
	if len(body) != fetchRequestBytes {
		return FetchRequest{}, fmt.Errorf("%w: fetch request is %d bytes, want %d", ErrInvalidBody, len(body), fetchRequestBytes)
	}
	return FetchRequest{
		Offset:   binary.BigEndian.Uint64(body),
		MaxBytes: binary.BigEndian.Uint32(body[8:]),
	}, nil
}

func (f FetchResponse) Encode() []byte {
	body := make([]byte, 0, fetchResponseHeaderBytes+len(f.Records))
	body = binary.BigEndian.AppendUint64(body, f.BaseOffset)
	body = binary.BigEndian.AppendUint64(body, f.HighWatermark)
	return append(body, f.Records...)
}

// Records points into body rather than being a copy
func DecodeFetchResponse(body []byte) (FetchResponse, error) {
	if len(body) < fetchResponseHeaderBytes {
		return FetchResponse{}, fmt.Errorf("%w: fetch response is %d bytes, want at least %d", ErrInvalidBody, len(body), fetchResponseHeaderBytes)
	}
	return FetchResponse{
		BaseOffset:    binary.BigEndian.Uint64(body),
		HighWatermark: binary.BigEndian.Uint64(body[8:]),
		Records:       body[fetchResponseHeaderBytes:],
	}, nil
}

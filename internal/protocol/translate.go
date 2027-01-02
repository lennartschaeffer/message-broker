package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const MaxFrameBytes = 4 << 20

const (
	sizeBytes           = 4
	requestHeaderBytes  = 1 + 1 + 4
	responseHeaderBytes = 4 + 2
)

const MaxRequestBodyBytes = MaxFrameBytes - requestHeaderBytes

var ErrInvalidFrameSize = errors.New("invalid frame size")

type RequestType uint8

const (
	Produce RequestType = 1
	Fetch   RequestType = 2
)

type ErrorCode uint16

const (
	ErrorNone               ErrorCode = 0
	ErrorUnknownRequestType ErrorCode = 1
	ErrorInvalidRequest     ErrorCode = 2 // the client's fault, retrying won't help
	ErrorInternal           ErrorCode = 3
	ErrorUnsupportedVersion ErrorCode = 4
	ErrorOffsetOutOfRange   ErrorCode = 5
)

func (c ErrorCode) String() string {
	switch c {
	case ErrorNone:
		return "none"
	case ErrorUnknownRequestType:
		return "unknown request type"
	case ErrorInvalidRequest:
		return "invalid request"
	case ErrorInternal:
		return "internal error"
	case ErrorUnsupportedVersion:
		return "unsupported version"
	case ErrorOffsetOutOfRange:
		return "offset out of range"
	default:
		return "unknown error"
	}
}

const CurrentVersion uint8 = 1

// request:  [size u32][type u8][version u8][correlationID u32][body]
// response: [size u32][correlationID u32][error u16][body]
type Request struct {
	Type          RequestType
	Version       uint8
	CorrelationID uint32
	Body          []byte
}

type Response struct {
	CorrelationID uint32
	Error         ErrorCode
	Body          []byte
}

func ReadRequest(r io.Reader) (Request, error) {
	frame, err := readFrame(r, requestHeaderBytes)
	if err != nil {
		return Request{}, err
	}
	return Request{
		Type:          RequestType(frame[0]),
		Version:       frame[1],
		CorrelationID: binary.BigEndian.Uint32(frame[2:]),
		Body:          frame[requestHeaderBytes:],
	}, nil
}

func WriteRequest(w io.Writer, req Request) error {
	header := make([]byte, 0, requestHeaderBytes)
	header = append(header, byte(req.Type), req.Version)
	header = binary.BigEndian.AppendUint32(header, req.CorrelationID)
	return writeFrame(w, header, req.Body)
}

func ReadResponse(r io.Reader) (Response, error) {
	frame, err := readFrame(r, responseHeaderBytes)
	if err != nil {
		return Response{}, err
	}
	return Response{
		CorrelationID: binary.BigEndian.Uint32(frame),
		Error:         ErrorCode(binary.BigEndian.Uint16(frame[4:])),
		Body:          frame[responseHeaderBytes:],
	}, nil
}

func WriteResponse(w io.Writer, resp Response) error {
	header := make([]byte, 0, responseHeaderBytes)
	header = binary.BigEndian.AppendUint32(header, resp.CorrelationID)
	header = binary.BigEndian.AppendUint16(header, uint16(resp.Error))
	return writeFrame(w, header, resp.Body)
}

// returns everything after the size field
func readFrame(r io.Reader, headerBytes int) ([]byte, error) {
	var sizeField [sizeBytes]byte
	if _, err := io.ReadFull(r, sizeField[:]); err != nil {
		if err == io.EOF {
			return nil, io.EOF
		}
		return nil, fmt.Errorf("reading frame size: %w", err)
	}

	size := binary.BigEndian.Uint32(sizeField[:])
	if size < uint32(headerBytes) || size > MaxFrameBytes {
		return nil, fmt.Errorf("%w: %d, must be between %d and %d", ErrInvalidFrameSize, size, headerBytes, MaxFrameBytes)
	}

	frame := make([]byte, size)
	if _, err := io.ReadFull(r, frame); err != nil {
		// nothing after the size is still partway through a frame, but ReadFull can't know that
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("reading frame: %w", err)
	}
	return frame, nil
}

func writeFrame(w io.Writer, header, body []byte) error {
	size := len(header) + len(body)
	if size > MaxFrameBytes {
		return fmt.Errorf("%w: %d, must be at most %d", ErrInvalidFrameSize, size, MaxFrameBytes)
	}

	frame := make([]byte, 0, sizeBytes+size)
	frame = binary.BigEndian.AppendUint32(frame, uint32(size))
	frame = append(frame, header...)
	frame = append(frame, body...)
	if _, err := w.Write(frame); err != nil {
		return fmt.Errorf("writing frame: %w", err)
	}
	return nil
}

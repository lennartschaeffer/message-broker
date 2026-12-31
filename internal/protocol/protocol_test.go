package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"
	"testing/iotest"
)

// checks the exact bytes, since a round trip can't notice a mistake made in both directions
func TestWireFormat(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteRequest(&buf, Request{Type: Fetch, Version: 3, CorrelationID: 0x01020304, Body: []byte("hi")}); err != nil {
		t.Fatalf("WriteRequest: %v", err)
	}
	want := []byte{0, 0, 0, 8, 2, 3, 1, 2, 3, 4, 'h', 'i'}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Errorf("request = %v, want %v", buf.Bytes(), want)
	}

	buf.Reset()
	if err := WriteResponse(&buf, Response{CorrelationID: 0x01020304, Error: 0x0506, Body: []byte("hi")}); err != nil {
		t.Fatalf("WriteResponse: %v", err)
	}
	want = []byte{0, 0, 0, 8, 1, 2, 3, 4, 5, 6, 'h', 'i'}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Errorf("response = %v, want %v", buf.Bytes(), want)
	}
}

// several frames back to back, through a reader that returns one byte at a time
func TestReadRequestsFromStream(t *testing.T) {
	requests := []Request{
		{Type: Produce, Version: 1, CorrelationID: 1, Body: []byte("records")},
		{Type: Produce, Version: 1, CorrelationID: 2, Body: []byte{}},
		{Type: Fetch, Version: 1, CorrelationID: 3, Body: FetchRequest{Offset: 7, MaxBytes: 100}.Encode()},
	}
	var buf bytes.Buffer
	for _, req := range requests {
		if err := WriteRequest(&buf, req); err != nil {
			t.Fatalf("WriteRequest: %v", err)
		}
	}

	r := iotest.OneByteReader(&buf)
	for _, want := range requests {
		got, err := ReadRequest(r)
		if err != nil {
			t.Fatalf("ReadRequest: %v", err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v, want %+v", got, want)
		}
	}
	if _, err := ReadRequest(r); err != io.EOF {
		t.Errorf("after the last frame: err = %v, want io.EOF", err)
	}
}

func TestResponseRoundTrip(t *testing.T) {
	want := Response{CorrelationID: 9, Error: 4, Body: []byte("body")}
	var buf bytes.Buffer
	if err := WriteResponse(&buf, want); err != nil {
		t.Fatalf("WriteResponse: %v", err)
	}
	got, err := ReadResponse(&buf)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

// cuts a frame at every possible point
func TestReadRequestCutShort(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteRequest(&buf, Request{Type: Produce, Body: []byte("records")}); err != nil {
		t.Fatalf("WriteRequest: %v", err)
	}
	frame := buf.Bytes()

	if _, err := ReadRequest(bytes.NewReader(nil)); err != io.EOF {
		t.Errorf("no bytes: err = %v, want io.EOF", err)
	}
	for n := 1; n < len(frame); n++ {
		_, err := ReadRequest(bytes.NewReader(frame[:n]))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%d of %d bytes: err = %v, want io.ErrUnexpectedEOF", n, len(frame), err)
		}
	}
}

func TestReadRejectsInvalidSize(t *testing.T) {
	for _, size := range []uint32{0, 5, MaxFrameBytes + 1, 1<<32 - 1} {
		frame := binary.BigEndian.AppendUint32(nil, size)
		if _, err := ReadRequest(bytes.NewReader(frame)); !errors.Is(err, ErrInvalidFrameSize) {
			t.Errorf("ReadRequest with size %d: err = %v, want ErrInvalidFrameSize", size, err)
		}
		if _, err := ReadResponse(bytes.NewReader(frame)); !errors.Is(err, ErrInvalidFrameSize) {
			t.Errorf("ReadResponse with size %d: err = %v, want ErrInvalidFrameSize", size, err)
		}
	}
}

func TestFrameSizeLimit(t *testing.T) {
	var buf bytes.Buffer
	body := make([]byte, MaxFrameBytes-requestHeaderBytes+1)

	if err := WriteRequest(&buf, Request{Body: body}); !errors.Is(err, ErrInvalidFrameSize) {
		t.Errorf("one byte too large: err = %v, want ErrInvalidFrameSize", err)
	}
	if buf.Len() != 0 {
		t.Errorf("rejected frame still wrote %d bytes", buf.Len())
	}

	if err := WriteRequest(&buf, Request{Body: body[1:]}); err != nil {
		t.Fatalf("largest frame: %v", err)
	}
	if _, err := ReadRequest(&buf); err != nil {
		t.Errorf("reading the largest frame: %v", err)
	}
}

func TestBodyRoundTrip(t *testing.T) {
	produceResp := ProduceResponse{BaseOffset: 1 << 40}
	if got, err := DecodeProduceResponse(produceResp.Encode()); err != nil || got != produceResp {
		t.Errorf("got %+v, %v, want %+v", got, err, produceResp)
	}

	fetchReq := FetchRequest{Offset: 1 << 40, MaxBytes: 512}
	if got, err := DecodeFetchRequest(fetchReq.Encode()); err != nil || got != fetchReq {
		t.Errorf("got %+v, %v, want %+v", got, err, fetchReq)
	}

	// no records is what a consumer that has caught up gets
	for _, records := range [][]byte{[]byte("records"), {}} {
		fetchResp := FetchResponse{BaseOffset: 1 << 40, HighWatermark: 1<<40 + 5, Records: records}
		if got, err := DecodeFetchResponse(fetchResp.Encode()); err != nil || !reflect.DeepEqual(got, fetchResp) {
			t.Errorf("got %+v, %v, want %+v", got, err, fetchResp)
		}
	}
}

func TestDecodeRejectsWrongLength(t *testing.T) {
	for n := range 32 {
		body := make([]byte, n)

		_, err := DecodeProduceResponse(body)
		checkBodyErr(t, "produce response", n, err, n == 8)

		_, err = DecodeFetchRequest(body)
		checkBodyErr(t, "fetch request", n, err, n == 12)

		_, err = DecodeFetchResponse(body)
		checkBodyErr(t, "fetch response", n, err, n >= 16)
	}
}

func checkBodyErr(t *testing.T, name string, n int, err error, valid bool) {
	t.Helper()
	if valid && err != nil {
		t.Errorf("%s of %d bytes: unexpected error %v", name, n, err)
	}
	if !valid && !errors.Is(err, ErrInvalidBody) {
		t.Errorf("%s of %d bytes: err = %v, want ErrInvalidBody", name, n, err)
	}
}

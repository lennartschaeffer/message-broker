package server

import (
	"bytes"
	"math"
	"testing"

	"message-broker/internal/protocol"
	"message-broker/internal/storage"
)

func fetchRequest(offset uint64, maxBytes uint32) protocol.Request {
	body := protocol.FetchRequest{Offset: offset, MaxBytes: maxBytes}.Encode()
	return protocol.Request{Type: protocol.Fetch, Version: protocol.CurrentVersion, CorrelationID: 9, Body: body}
}

func checkFetch(t *testing.T, resp protocol.Response, wantOffset, wantHighWatermark uint64, wantRecords []byte) {
	t.Helper()
	if resp.Error != protocol.ErrorNone {
		t.Fatalf("error code = %d, want none", resp.Error)
	}
	fetched, err := protocol.DecodeFetchResponse(resp.Body)
	if err != nil {
		t.Fatalf("DecodeFetchResponse: %v", err)
	}
	if fetched.BaseOffset != wantOffset || fetched.HighWatermark != wantHighWatermark {
		t.Errorf("base offset, high watermark = %d, %d, want %d, %d",
			fetched.BaseOffset, fetched.HighWatermark, wantOffset, wantHighWatermark)
	}
	if !bytes.Equal(fetched.Records, wantRecords) {
		t.Errorf("records = %q, want %q", fetched.Records, wantRecords)
	}
}

func TestFetch(t *testing.T) {
	addr, _ := startServer(t)
	conn := dial(t, addr)
	checkProduce(t, conn, 1, encodeRecords("a", "b", "c"), 0)

	checkFetch(t, send(t, conn, fetchRequest(0, 1000)), 0, 3, encodeRecords("a", "b", "c"))
	checkFetch(t, send(t, conn, fetchRequest(1, 1000)), 1, 3, encodeRecords("b", "c"))
	checkFetch(t, send(t, conn, fetchRequest(1, 0)), 1, 3, encodeRecords("b"))
	checkFetch(t, send(t, conn, fetchRequest(3, 1000)), 3, 3, nil) // caught up
}

func TestRejectedFetches(t *testing.T) {
	addr, _ := startServer(t)
	conn := dial(t, addr)
	checkProduce(t, conn, 1, encodeRecords("a"), 0)

	for _, offset := range []uint64{2, math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64} {
		if resp := send(t, conn, fetchRequest(offset, 1000)); resp.Error != protocol.ErrorOffsetOutOfRange {
			t.Errorf("offset %d: error code = %d, want ErrorOffsetOutOfRange", offset, resp.Error)
		}
	}

	invalid := fetchRequest(0, 1000)
	invalid.Body = invalid.Body[1:]
	if resp := send(t, conn, invalid); resp.Error != protocol.ErrorInvalidRequest {
		t.Errorf("short body: error code = %d, want ErrorInvalidRequest", resp.Error)
	}
}

// the segment holds more than fits in a frame
func TestFetchFitsInFrame(t *testing.T) {
	log, err := storage.Open(t.TempDir(), storage.Config{
		MaxPayloadBytes:    1 << 20,
		MaxSegmentBytes:    16 << 20,
		MaxLogBytes:        1 << 30,
		IndexIntervalBytes: 4 << 10,
		FsyncPolicy:        storage.FsyncNone,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer log.Close()
	for range 5 {
		if _, err := log.Append(make([]byte, 1<<20)); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}

	resp := newServer(t, log).handle(fetchRequest(0, math.MaxUint32))
	var frame bytes.Buffer
	if err := protocol.WriteResponse(&frame, resp); err != nil {
		t.Fatalf("WriteResponse: %v", err)
	}
	fetched, err := protocol.DecodeFetchResponse(resp.Body)
	if err != nil {
		t.Fatalf("DecodeFetchResponse: %v", err)
	}
	if len(fetched.Records) != protocol.MaxFetchRecordBytes {
		t.Errorf("got %d record bytes, want %d", len(fetched.Records), protocol.MaxFetchRecordBytes)
	}
}

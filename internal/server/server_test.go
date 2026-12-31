package server

import (
	"net"
	"testing"
	"time"

	"message-broker/internal/protocol"
	"message-broker/internal/record"
	"message-broker/internal/storage"
)

func startServer(t *testing.T) (addr string, log *storage.Log) {
	t.Helper()
	log, err := storage.Open(t.TempDir(), storage.Config{
		MaxPayloadBytes:    1 << 10,
		MaxSegmentBytes:    1 << 20,
		MaxLogBytes:        1 << 30,
		IndexIntervalBytes: 4 << 10,
		FsyncPolicy:        storage.FsyncNone,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { log.Close() })

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })

	go New(log).Serve(listener)
	return listener.Addr().String(), log
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	return conn
}

func encodeRecords(payloads ...string) []byte {
	var body []byte
	for _, payload := range payloads {
		body = record.Append(body, []byte(payload))
	}
	return body
}

func send(t *testing.T, conn net.Conn, req protocol.Request) protocol.Response {
	t.Helper()
	if err := protocol.WriteRequest(conn, req); err != nil {
		t.Fatalf("WriteRequest: %v", err)
	}
	resp, err := protocol.ReadResponse(conn)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	if resp.CorrelationID != req.CorrelationID {
		t.Fatalf("correlation ID = %d, want %d", resp.CorrelationID, req.CorrelationID)
	}
	return resp
}

func checkProduce(t *testing.T, conn net.Conn, id uint32, body []byte, wantOffset uint64) {
	t.Helper()
	resp := send(t, conn, protocol.Request{Type: protocol.Produce, CorrelationID: id, Body: body})
	if resp.Error != protocol.ErrorNone {
		t.Fatalf("error code = %d, want none", resp.Error)
	}
	produced, err := protocol.DecodeProduceResponse(resp.Body)
	if err != nil {
		t.Fatalf("DecodeProduceResponse: %v", err)
	}
	if produced.BaseOffset != wantOffset {
		t.Fatalf("base offset = %d, want %d", produced.BaseOffset, wantOffset)
	}
}

func TestProduce(t *testing.T) {
	addr, log := startServer(t)
	conn := dial(t, addr)

	checkProduce(t, conn, 1, encodeRecords("a", "b", "c"), 0)
	checkProduce(t, conn, 2, encodeRecords("d"), 3)

	for offset, want := range []string{"a", "b", "c", "d"} {
		got, err := log.Read(offset)
		if err != nil || string(got) != want {
			t.Errorf("Read(%d) = %q, %v, want %q", offset, got, err, want)
		}
	}
}

// the first client stays connected while the second is served
func TestTwoClients(t *testing.T) {
	addr, _ := startServer(t)
	first := dial(t, addr)
	second := dial(t, addr)

	checkProduce(t, first, 1, encodeRecords("a"), 0)
	checkProduce(t, second, 1, encodeRecords("b"), 1)
	checkProduce(t, first, 2, encodeRecords("c"), 2)
}

func TestRejectedRequests(t *testing.T) {
	valid := encodeRecords("a", "b")
	corrupt := encodeRecords("a", "b")
	corrupt[len(corrupt)-1] ^= 0xff

	tests := []struct {
		name string
		req  protocol.Request
		want protocol.ErrorCode
	}{
		{"corrupt second record", protocol.Request{Type: protocol.Produce, Body: corrupt}, protocol.ErrorInvalidRequest},
		{"incomplete second record", protocol.Request{Type: protocol.Produce, Body: valid[:len(valid)-1]}, protocol.ErrorInvalidRequest},
		{"no records", protocol.Request{Type: protocol.Produce}, protocol.ErrorInvalidRequest},
		{"unknown type", protocol.Request{Type: 99}, protocol.ErrorUnknownRequestType},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			addr, _ := startServer(t)
			conn := dial(t, addr)

			tt.req.CorrelationID = 7
			if resp := send(t, conn, tt.req); resp.Error != tt.want {
				t.Errorf("error code = %d, want %d", resp.Error, tt.want)
			}
			// the connection still works, and nothing was appended
			checkProduce(t, conn, 8, valid, 0)
		})
	}
}

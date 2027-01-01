package server

import (
	"bytes"
	"errors"
	"io"
	stdlog "log"
	"net"
	"strings"
	"testing"
	"time"

	"message-broker/internal/protocol"
	"message-broker/internal/record"
	"message-broker/internal/storage"
)

func openLog(t *testing.T) *storage.Log {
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
	return log
}

func newServer(t *testing.T, log *storage.Log) *Server {
	t.Helper()
	srv, err := New(log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return srv
}

// returns everything logged until the test ends
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var output bytes.Buffer
	previous := stdlog.Writer()
	stdlog.SetOutput(&output)
	t.Cleanup(func() { stdlog.SetOutput(previous) })
	return &output
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	return listener
}

func startServer(t *testing.T) (addr string, log *storage.Log) {
	t.Helper()
	log = openLog(t)
	listener := listen(t)
	srv := newServer(t, log)
	t.Cleanup(func() { srv.Close() })

	go srv.Serve(listener)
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

func produceRequest(id uint32, body []byte) protocol.Request {
	return protocol.Request{Type: protocol.Produce, Version: protocol.CurrentVersion, CorrelationID: id, Body: body}
}

func checkProduce(t *testing.T, conn net.Conn, id uint32, body []byte, wantOffset uint64) {
	t.Helper()
	resp := send(t, conn, produceRequest(id, body))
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
		{"corrupt second record", produceRequest(7, corrupt), protocol.ErrorInvalidRequest},
		{"incomplete second record", produceRequest(7, valid[:len(valid)-1]), protocol.ErrorInvalidRequest},
		{"no records", produceRequest(7, nil), protocol.ErrorInvalidRequest},
		{"unknown type", protocol.Request{Type: 99, Version: protocol.CurrentVersion}, protocol.ErrorUnknownRequestType},
		{"future version", protocol.Request{Type: protocol.Produce, Version: protocol.CurrentVersion + 1, Body: valid}, protocol.ErrorUnsupportedVersion},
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

func TestStorageErrorIsLogged(t *testing.T) {
	log := openLog(t)
	log.Close()

	output := captureLog(t)
	_, code := newServer(t, log).handleProduce(encodeRecords("a"))
	if code != protocol.ErrorInternal {
		t.Errorf("error code = %d, want ErrorInternal", code)
	}
	if !strings.Contains(output.String(), storage.ErrClosed.Error()) {
		t.Errorf("logged %q, want it to contain %q", output.String(), storage.ErrClosed)
	}
}

func TestFailedResponseIsLogged(t *testing.T) {
	srv := newServer(t, openLog(t))
	output := captureLog(t)
	client, conn := net.Pipe()
	srv.addConn(conn)

	go func() {
		protocol.WriteRequest(client, produceRequest(1, encodeRecords("a")))
		client.Close() // without reading the response
	}()
	srv.serveConn(conn)

	if !strings.Contains(output.String(), "error writing response") {
		t.Errorf("logged %q, want a failed response", output.String())
	}
}

func TestMaxPayloadHasToBeFetchable(t *testing.T) {
	for _, tt := range []struct {
		maxPayloadBytes int
		wantErr         bool
	}{
		{maxFetchablePayloadBytes, false},
		{maxFetchablePayloadBytes + 1, true},
	} {
		log, err := storage.Open(t.TempDir(), storage.Config{
			MaxPayloadBytes:    tt.maxPayloadBytes,
			MaxSegmentBytes:    16 << 20,
			MaxLogBytes:        1 << 30,
			IndexIntervalBytes: 4 << 10,
			FsyncPolicy:        storage.FsyncNone,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer log.Close()

		srv, err := New(log)
		if (err != nil) != tt.wantErr {
			t.Errorf("MaxPayloadBytes %d: err = %v, want error: %t", tt.maxPayloadBytes, err, tt.wantErr)
		}
		if err != nil {
			continue
		}

		// the limit is only right if the largest payload makes it into a frame
		if _, err := log.Append(make([]byte, tt.maxPayloadBytes)); err != nil {
			t.Fatalf("Append: %v", err)
		}
		resp := srv.handle(fetchRequest(0, 0))
		if resp.Error != protocol.ErrorNone {
			t.Errorf("fetch: error code = %d, want none", resp.Error)
		}
		if err := protocol.WriteResponse(io.Discard, resp); err != nil {
			t.Errorf("WriteResponse: %v", err)
		}
	}
}

func waitFor[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func TestCloseDisconnectsIdleClients(t *testing.T) {
	listener := listen(t)
	srv := newServer(t, openLog(t))
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(listener) }()

	conn := dial(t, listener.Addr().String())
	checkProduce(t, conn, 1, encodeRecords("a"), 0)

	closeErr := make(chan error, 1)
	go func() { closeErr <- srv.Close() }()
	if err := waitFor(t, "Close", closeErr); err != nil {
		t.Errorf("Close: %v", err)
	}
	if err := waitFor(t, "Serve", serveErr); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Serve returned %v, want net.ErrClosed", err)
	}
	if _, err := protocol.ReadResponse(conn); err != io.EOF {
		t.Errorf("idle client: err = %v, want io.EOF", err)
	}
	if err := srv.Serve(listen(t)); !errors.Is(err, net.ErrClosed) {
		t.Errorf("Serve after Close returned %v, want net.ErrClosed", err)
	}
}

func TestCloseWaitsForRequestInProgress(t *testing.T) {
	srv := newServer(t, openLog(t))
	// a pipe has no buffer, so the server can't finish until the response is read
	client, conn := net.Pipe()
	defer client.Close()
	client.SetDeadline(time.Now().Add(2 * time.Second))
	srv.addConn(conn)
	go srv.serveConn(conn)

	if err := protocol.WriteRequest(client, produceRequest(1, encodeRecords("a"))); err != nil {
		t.Fatalf("WriteRequest: %v", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- srv.Close() }()

	select {
	case <-closed:
		t.Fatal("Close returned before the response was sent")
	case <-time.After(50 * time.Millisecond):
	}

	resp, err := protocol.ReadResponse(client)
	if err != nil || resp.Error != protocol.ErrorNone {
		t.Errorf("response = %+v, %v, want success", resp, err)
	}
	waitFor(t, "Close", closed)
}

// fails the first Accept
type flakyListener struct {
	net.Listener
	failed bool
}

func (l *flakyListener) Accept() (net.Conn, error) {
	if !l.failed {
		l.failed = true
		return nil, errors.New("too many open files")
	}
	return l.Listener.Accept()
}

func TestServeSurvivesFailedAccept(t *testing.T) {
	listener := listen(t)
	srv := newServer(t, openLog(t))
	t.Cleanup(func() { srv.Close() })
	go srv.Serve(&flakyListener{Listener: listener})

	conn := dial(t, listener.Addr().String())
	checkProduce(t, conn, 1, encodeRecords("a"), 0)
}

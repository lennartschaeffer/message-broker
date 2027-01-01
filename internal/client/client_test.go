package client

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"message-broker/internal/protocol"
	"message-broker/internal/server"
	"message-broker/internal/storage"
)

func startBroker(t *testing.T) (*Client, *storage.Log) {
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
	srv, err := server.New(log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	go srv.Serve(listener)
	t.Cleanup(func() {
		srv.Close()
		listener.Close()
	})

	c, err := Dial(listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c, log
}

func checkProduce(t *testing.T, c *Client, wantOffset int, payloads ...string) {
	t.Helper()
	var batch [][]byte
	for _, payload := range payloads {
		batch = append(batch, []byte(payload))
	}
	got, err := c.Produce(batch)
	if err != nil {
		t.Fatalf("Produce: %v", err)
	}
	if got != wantOffset {
		t.Fatalf("offset = %d, want %d", got, wantOffset)
	}
}

func checkBrokerError(t *testing.T, err error, want protocol.ErrorCode) {
	t.Helper()
	var brokerErr BrokerError
	if !errors.As(err, &brokerErr) {
		t.Errorf("err = %v, want a BrokerError", err)
		return
	}
	if brokerErr.Code != want {
		t.Errorf("code = %d, want %d", brokerErr.Code, want)
	}
}

func TestProduce(t *testing.T) {
	c, log := startBroker(t)
	checkProduce(t, c, 0, "a", "b")
	checkProduce(t, c, 2, "c")

	for offset, want := range []string{"a", "b", "c"} {
		got, err := log.Read(offset)
		if err != nil || string(got) != want {
			t.Errorf("Read(%d) = %q, %v, want %q", offset, got, err, want)
		}
	}
}

// the connection is still fine after these
func TestRejectedProduce(t *testing.T) {
	c, _ := startBroker(t)
	_, err := c.Produce(nil)
	checkBrokerError(t, err, protocol.ErrorInvalidRequest)

	tooLarge := make([]byte, protocol.MaxFrameBytes)
	if _, err := c.Produce([][]byte{tooLarge}); !errors.Is(err, protocol.ErrInvalidFrameSize) {
		t.Errorf("batch larger than a frame: err = %v, want ErrInvalidFrameSize", err)
	}
	checkProduce(t, c, 0, "a")
}

// run with -race
func TestConcurrentProduce(t *testing.T) {
	c, log := startBroker(t)
	var wg sync.WaitGroup
	for i := range 20 {
		payload := []byte{byte(i)}
		wg.Go(func() {
			offset, err := c.Produce([][]byte{payload})
			if err != nil {
				t.Errorf("Produce: %v", err)
				return
			}
			got, err := log.Read(offset)
			if err != nil || string(got) != string(payload) {
				t.Errorf("Read(%d) = %v, %v, want %v", offset, got, err, payload)
			}
		})
	}
	wg.Wait()
}

// reads one request, then calls respond
func startFakeBroker(t *testing.T, timeout time.Duration, respond func(broker net.Conn, req protocol.Request)) *Client {
	t.Helper()
	conn, broker := net.Pipe()
	c := newClient(conn, timeout)
	t.Cleanup(func() {
		c.Close()
		broker.Close()
	})

	go func() {
		req, err := protocol.ReadRequest(broker)
		if err != nil {
			t.Errorf("fake broker: %v", err)
			return
		}
		respond(broker, req)
	}()
	return c
}

func checkBroken(t *testing.T, c *Client, want error) {
	t.Helper()
	if _, err := c.Produce([][]byte{[]byte("a")}); err != want {
		t.Errorf("next call: err = %v, want the same error as before: %v", err, want)
	}
}

func TestTimeoutBreaksConnection(t *testing.T) {
	disconnected := make(chan error, 1)
	c := startFakeBroker(t, 100*time.Millisecond, func(broker net.Conn, _ protocol.Request) {
		_, err := protocol.ReadRequest(broker) // never answers, just waits for the client to hang up
		disconnected <- err
	})

	_, err := c.Produce([][]byte{[]byte("a")})
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("err = %v, want a timeout", err)
	}
	select {
	case err := <-disconnected:
		if err != io.EOF {
			t.Errorf("broker got %v, want io.EOF", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("the connection is still open after a timeout")
	}
	checkBroken(t, c, err)
}

// over TCP, since closing a pipe twice isn't an error
func TestBrokerDisconnects(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		protocol.ReadRequest(conn)
		conn.Close()
	}()

	c, err := Dial(listener.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	_, err = c.Produce([][]byte{[]byte("a")})
	if !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		t.Errorf("err = %v, want io.ErrUnexpectedEOF and not io.EOF", err)
	}
	if err := c.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func TestNoTimeout(t *testing.T) {
	c, _ := startBroker(t)
	addr := c.conn.RemoteAddr().String()

	unlimited, err := Dial(addr, 0)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer unlimited.Close()
	checkProduce(t, unlimited, 0, "a")
}

func TestDisconnectMidResponse(t *testing.T) {
	c := startFakeBroker(t, 2*time.Second, func(broker net.Conn, req protocol.Request) {
		var frame bytes.Buffer
		body := protocol.ProduceResponse{BaseOffset: 1}.Encode()
		protocol.WriteResponse(&frame, protocol.Response{CorrelationID: req.CorrelationID, Body: body})
		broker.Write(frame.Bytes()[:frame.Len()-1])
		broker.Close()
	})

	_, err := c.Produce([][]byte{[]byte("a")})
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
	checkBroken(t, c, err)
}

func TestCloseDuringRequest(t *testing.T) {
	requestRead := make(chan struct{})
	c := startFakeBroker(t, time.Minute, func(net.Conn, protocol.Request) {
		close(requestRead) // never answers
	})

	produceErr := make(chan error, 1)
	go func() {
		_, err := c.Produce([][]byte{[]byte("a")})
		produceErr <- err
	}()
	<-requestRead
	c.Close()

	select {
	case err := <-produceErr:
		if err == nil {
			t.Error("Produce succeeded, want an error")
		}
	case <-time.After(2 * time.Second):
		t.Error("Produce is still waiting after Close")
	}
}

func TestWrongCorrelationID(t *testing.T) {
	conn, broker := net.Pipe()
	defer broker.Close()
	c := newClient(conn, 2*time.Second)
	defer c.Close()

	go func() {
		req, err := protocol.ReadRequest(broker)
		if err != nil {
			return
		}
		protocol.WriteResponse(broker, protocol.Response{CorrelationID: req.CorrelationID + 1})
	}()
	if _, err := c.Produce([][]byte{[]byte("a")}); err == nil || c.broken == nil {
		t.Errorf("err = %v, broken = %v, want both set", err, c.broken)
	}
}

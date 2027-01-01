package client

import (
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"message-broker/internal/protocol"
	"message-broker/internal/record"
)

func checkPayloads(t *testing.T, got [][]byte, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d payloads %q, want %q", len(got), got, want)
	}
	for i := range want {
		if string(got[i]) != want[i] {
			t.Errorf("payload %d = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestFetch(t *testing.T) {
	c, _ := startBroker(t)
	checkProduce(t, c, 0, "a", "b", "c")
	recordBytes := record.HeaderBytes + 1

	tests := []struct {
		name             string
		offset, maxBytes int
		want             []string
	}{
		{"all", 0, 1000, []string{"a", "b", "c"}},
		{"from the middle", 1, 1000, []string{"b", "c"}},
		{"last record cut short", 0, 3*recordBytes - 1, []string{"a", "b"}},
		{"first record larger than maxBytes", 0, 1, []string{"a"}},
		{"caught up", 3, 1000, nil},
		{"maxBytes larger than a uint32", 0, 1 << 32, []string{"a", "b", "c"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payloads, highWatermark, err := c.Fetch(tt.offset, tt.maxBytes)
			if err != nil {
				t.Fatalf("Fetch: %v", err)
			}
			checkPayloads(t, payloads, tt.want...)
			if highWatermark != 3 {
				t.Errorf("high watermark = %d, want 3", highWatermark)
			}
		})
	}

	if _, _, err := c.Fetch(0, -1); err == nil {
		t.Error("negative maxBytes: want an error")
	}
	_, _, err := c.Fetch(4, 1000) // past the high watermark
	checkBrokerError(t, err, protocol.ErrorOffsetOutOfRange)
	checkProduce(t, c, 3, "d") // the connection is still fine
}

// batches end partway through a record, and the next fetch has to pick up from there
func TestFetchResumes(t *testing.T) {
	c, _ := startBroker(t)
	var want []string
	for i := range 50 {
		want = append(want, fmt.Sprintf("payload %d", i))
	}
	checkProduce(t, c, 0, want...)

	var got [][]byte
	fetches := 0
	for offset, highWatermark := 0, len(want); offset < highWatermark; {
		payloads, newHighWatermark, err := c.Fetch(offset, 100)
		if err != nil {
			t.Fatalf("Fetch(%d): %v", offset, err)
		}
		if len(payloads) == 0 {
			t.Fatalf("Fetch(%d) returned nothing before the high watermark", offset)
		}
		got = append(got, payloads...)
		offset += len(payloads)
		highWatermark = newHighWatermark
		fetches++
	}
	checkPayloads(t, got, want...)
	if fetches < 2 {
		t.Errorf("took %d fetches, want several", fetches)
	}
}

// a broker that answers one fetch with the given records
func fetchFrom(t *testing.T, records []byte) ([][]byte, error) {
	t.Helper()
	conn, broker := net.Pipe()
	defer broker.Close()
	c := newClient(conn, 2*time.Second)
	defer c.Close()

	go func() {
		req, err := protocol.ReadRequest(broker)
		if err != nil {
			return
		}
		body := protocol.FetchResponse{HighWatermark: 2, Records: records}.Encode()
		protocol.WriteResponse(broker, protocol.Response{CorrelationID: req.CorrelationID, Body: body})
	}()
	payloads, _, err := c.Fetch(0, 1000)
	return payloads, err
}

func TestFetchWrongBaseOffset(t *testing.T) {
	c := startFakeBroker(t, 2*time.Second, func(broker net.Conn, req protocol.Request) {
		records := record.Append(nil, []byte("a"))
		body := protocol.FetchResponse{BaseOffset: 4, HighWatermark: 6, Records: records}.Encode()
		protocol.WriteResponse(broker, protocol.Response{CorrelationID: req.CorrelationID, Body: body})
	})
	payloads, _, err := c.Fetch(5, 1000)
	if err == nil {
		t.Error("want an error")
	}
	checkPayloads(t, payloads)
}

func TestFetchInvalidRecords(t *testing.T) {
	first := record.Append(nil, []byte("a"))
	both := record.Append(first, []byte("b"))
	both[len(both)-1] ^= 0xff

	payloads, err := fetchFrom(t, both)
	if !errors.Is(err, record.ErrCorrupt) {
		t.Errorf("corrupt second record: err = %v, want ErrCorrupt", err)
	}
	checkPayloads(t, payloads, "a")

	// without a whole record the consumer would never get any further
	payloads, err = fetchFrom(t, first[:len(first)-1])
	if !errors.Is(err, record.ErrIncomplete) {
		t.Errorf("incomplete first record: err = %v, want ErrIncomplete", err)
	}
	checkPayloads(t, payloads)
}

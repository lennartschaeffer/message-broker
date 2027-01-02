package client

import (
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"message-broker/internal/protocol"
	"message-broker/internal/record"
)

func newProducer(t *testing.T, c *Client, maxRecords int, linger time.Duration) *Producer {
	t.Helper()
	p, err := NewProducer(c, ProducerConfig{MaxBatchRecords: maxRecords, MaxRecordBytes: 100, Linger: linger})
	if err != nil {
		t.Fatalf("NewProducer: %v", err)
	}
	t.Cleanup(p.Close)
	return p
}

// remembers how many records each request had
type batchBroker struct {
	mu    sync.Mutex
	sizes []int
}

func (b *batchBroker) batchSizes() []int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.sizes)
}

func startBatchBroker(t *testing.T, delay time.Duration, code protocol.ErrorCode) (*Client, *batchBroker) {
	t.Helper()
	conn, broker := net.Pipe()
	c := newClient(conn, 5*time.Second)
	t.Cleanup(func() {
		c.Close()
		broker.Close()
	})

	b := &batchBroker{}
	go func() {
		nextOffset := 0
		for {
			req, err := protocol.ReadRequest(broker)
			if err != nil {
				return
			}
			records := 0
			for body := req.Body; len(body) > 0; records++ {
				if _, body, err = record.Decode(body); err != nil {
					t.Errorf("fake broker: %v", err)
					return
				}
			}
			b.mu.Lock()
			b.sizes = append(b.sizes, records)
			b.mu.Unlock()

			time.Sleep(delay)
			res := protocol.Response{CorrelationID: req.CorrelationID, Error: code}
			if code == protocol.ErrorNone {
				res.Body = protocol.ProduceResponse{BaseOffset: uint64(nextOffset)}.Encode()
				nextOffset += records
			}
			if err := protocol.WriteResponse(broker, res); err != nil {
				return
			}
		}
	}()
	return c, b
}

// sends from n goroutines at once
func startSends(p *Producer, n int) chan []sendResult {
	results := make([]sendResult, n)
	finished := make(chan []sendResult, 1)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			offset, err := p.Send([]byte{byte(i)})
			results[i] = sendResult{offset: offset, err: err}
		})
	}
	go func() {
		wg.Wait()
		finished <- results
	}()
	return finished
}

func waitForSends(t *testing.T, finished chan []sendResult) []sendResult {
	t.Helper()
	select {
	case results := <-finished:
		return results
	case <-time.After(3 * time.Second):
		t.Fatal("Send is still waiting after 3s")
		return nil
	}
}

func checkAllSent(t *testing.T, results []sendResult) {
	t.Helper()
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("Send %d: %v", i, res.err)
		}
	}
}

func TestSendReturnsOwnOffset(t *testing.T) {
	c, log := startBroker(t)
	p := newProducer(t, c, 10, time.Millisecond)

	results := waitForSends(t, startSends(p, 100))

	checkAllSent(t, results)
	for i, res := range results {
		got, err := log.Read(res.offset)
		if err != nil || len(got) != 1 || got[0] != byte(i) {
			t.Errorf("Read(%d) = %v, %v, want [%d]", res.offset, got, err, i)
		}
	}
}

func TestFullBatchDoesNotLinger(t *testing.T) {
	c, broker := startBatchBroker(t, 0, protocol.ErrorNone)
	p := newProducer(t, c, 10, time.Minute)

	checkAllSent(t, waitForSends(t, startSends(p, 20)))

	if got := broker.batchSizes(); !slices.Equal(got, []int{10, 10}) {
		t.Errorf("batch sizes = %v, want [10 10]", got)
	}
}

func TestLingerRunsOut(t *testing.T) {
	c, broker := startBatchBroker(t, 0, protocol.ErrorNone)
	p := newProducer(t, c, 100, 100*time.Millisecond)

	start := time.Now()
	checkAllSent(t, waitForSends(t, startSends(p, 3)))

	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Errorf("sent after %s, want at least 100ms", elapsed)
	}
	if got := broker.batchSizes(); !slices.Equal(got, []int{3}) {
		t.Errorf("batch sizes = %v, want [3]", got)
	}
}

// records pile up while the previous batch is being sent
func TestZeroLingerStillBatches(t *testing.T) {
	c, broker := startBatchBroker(t, 50*time.Millisecond, protocol.ErrorNone)
	p := newProducer(t, c, 100, 0)

	checkAllSent(t, waitForSends(t, startSends(p, 50)))

	if got := broker.batchSizes(); len(got) > 3 {
		t.Errorf("batch sizes = %v, want at most 3 batches", got)
	}
}

func TestRecordTooLarge(t *testing.T) {
	c, _ := startBatchBroker(t, 0, protocol.ErrorNone)
	p := newProducer(t, c, 10, 0)
	if _, err := p.Send(make([]byte, 101)); !errors.Is(err, ErrRecordTooLarge) {
		t.Errorf("err = %v, want ErrRecordTooLarge", err)
	}
}

func TestBatchErrorReachesEveryCaller(t *testing.T) {
	c, _ := startBatchBroker(t, 0, protocol.ErrorInternal)
	p := newProducer(t, c, 5, time.Minute)
	for _, res := range waitForSends(t, startSends(p, 5)) {
		checkBrokerError(t, res.err, protocol.ErrorInternal)
	}
}

func TestCloseSendsWaitingRecords(t *testing.T) {
	c, broker := startBatchBroker(t, 0, protocol.ErrorNone)
	p := newProducer(t, c, 100, time.Minute)

	finished := startSends(p, 3)
	time.Sleep(50 * time.Millisecond) // lets them join the batch
	p.Close()

	if got := broker.batchSizes(); !slices.Equal(got, []int{3}) {
		t.Errorf("batch sizes after Close = %v, want [3]", got)
	}
	checkAllSent(t, waitForSends(t, finished))

	if _, err := p.Send([]byte("a")); !errors.Is(err, ErrProducerClosed) {
		t.Errorf("Send after Close: err = %v, want ErrProducerClosed", err)
	}
	p.Close() // closing twice is fine
}

func TestInvalidProducerConfig(t *testing.T) {
	c, _ := startBatchBroker(t, 0, protocol.ErrorNone)
	for _, cfg := range []ProducerConfig{
		{MaxBatchRecords: 0, MaxRecordBytes: 100},
		{MaxBatchRecords: 10, MaxRecordBytes: 0},
		{MaxBatchRecords: 10, MaxRecordBytes: 100, Linger: -1},
		{MaxBatchRecords: 5, MaxRecordBytes: 1 << 20},
	} {
		if _, err := NewProducer(c, cfg); err == nil {
			t.Errorf("NewProducer(%+v) succeeded, want an error", cfg)
		}
	}
}

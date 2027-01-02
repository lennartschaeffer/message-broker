package client

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"message-broker/internal/protocol"
	"message-broker/internal/record"
)

var ErrProducerClosed = errors.New("producer is closed")

var ErrRecordTooLarge = errors.New("record is too large")

type ProducerConfig struct {
	MaxBatchRecords int
	MaxRecordBytes  int           // shouldn't exceed the broker's limit, or it rejects the whole batch
	Linger          time.Duration // how long a batch waits for more records, 0 takes only those already waiting
}

func (cfg ProducerConfig) validate() error {
	if cfg.MaxBatchRecords <= 0 {
		return fmt.Errorf("MaxBatchRecords (%d) must be positive", cfg.MaxBatchRecords)
	}
	if cfg.MaxRecordBytes <= 0 {
		return fmt.Errorf("MaxRecordBytes (%d) must be positive", cfg.MaxRecordBytes)
	}
	if cfg.Linger < 0 {
		return fmt.Errorf("Linger (%s) can't be negative", cfg.Linger)
	}
	largestBatch := cfg.MaxBatchRecords * (record.HeaderBytes + cfg.MaxRecordBytes)
	if largestBatch > protocol.MaxRequestBodyBytes {
		return fmt.Errorf("a full batch (%d bytes) doesn't fit in a request (%d)", largestBatch, protocol.MaxRequestBodyBytes)
	}
	return nil
}

type sendReq struct {
	payload []byte
	done    chan sendResult
}

type sendResult struct {
	offset int
	err    error
}

// groups records from many callers into fewer requests
type Producer struct {
	client   *Client
	cfg      ProducerConfig
	requests chan sendReq
	loopDone chan struct{}
	mu       sync.RWMutex
	closed   bool
}

// the caller still has to close the client, after the producer
func NewProducer(c *Client, cfg ProducerConfig) (*Producer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	p := &Producer{
		client:   c,
		cfg:      cfg,
		requests: make(chan sendReq),
		loopDone: make(chan struct{}),
	}
	go p.sendLoop()
	return p, nil
}

// waits for the broker's reply, and returns the record's offset.
// after an error the record may still have been written
func (p *Producer) Send(payload []byte) (int, error) {
	if len(payload) > p.cfg.MaxRecordBytes {
		return 0, fmt.Errorf("%w: %d bytes, must be at most %d", ErrRecordTooLarge, len(payload), p.cfg.MaxRecordBytes)
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return 0, ErrProducerClosed
	}
	req := sendReq{payload: payload, done: make(chan sendResult, 1)}
	p.requests <- req
	p.mu.RUnlock()

	res := <-req.done
	return res.offset, res.err
}

func (p *Producer) sendLoop() {
	defer close(p.loopDone)
	for first := range p.requests {
		batch := p.collect(first)
		p.flush(batch)
	}
}

// returns a batch that starts with first, once it's full or the linger runs out
func (p *Producer) collect(first sendReq) []sendReq {
	batch := []sendReq{first}
	// no linger case
	if p.cfg.Linger == 0 {
		for len(batch) < p.cfg.MaxBatchRecords {
			select {
			case req, ok := <-p.requests:
				if !ok {
					return batch
				}
				batch = append(batch, req)
			default:
				return batch // nobody is waiting
			}
		}
		return batch
	}

	timer := time.NewTimer(p.cfg.Linger)

	for len(batch) < p.cfg.MaxBatchRecords {
		select {
		case req, ok := <-p.requests:
			{
				if !ok {
					return batch
				}
				batch = append(batch, req)
			}
		case <-timer.C:
			{
				return batch
			}
		}
	}
	return batch
}

// sends the batch in one request, then replies to every caller in it
func (p *Producer) flush(batch []sendReq) {
	var payloads [][]byte
	for _, req := range batch {
		payloads = append(payloads, req.payload)
	}
	firstOffset, err := p.client.Produce(payloads)
	for i, req := range batch {
		if err != nil {
			req.done <- sendResult{err: err}
			continue
		}
		req.done <- sendResult{offset: firstOffset + i}
	}
}

// sends the records that are still waiting, then stops
func (p *Producer) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.requests)
	p.mu.Unlock()
	<-p.loopDone
}

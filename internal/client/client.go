package client

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"message-broker/internal/protocol"
	"message-broker/internal/record"
)

type Client struct {
	conn    net.Conn
	timeout time.Duration
	mu      sync.Mutex // held for a whole round trip
	nextID  uint32
	broken  error // set once the connection can't be trusted any more
}

// the broker answered, but with an error. the connection is still fine
type BrokerError struct {
	Code protocol.ErrorCode
}

func (e BrokerError) Error() string {
	return fmt.Sprintf("broker returned error code %d (%s)", e.Code, e.Code)
}

// timeout applies to connecting, and to each request. 0 means no timeout
func Dial(addr string, timeout time.Duration) (*Client, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	return newClient(conn, timeout), nil
}

func newClient(conn net.Conn, timeout time.Duration) *Client {
	return &Client{conn: conn, timeout: timeout}
}

func (c *Client) Close() error {
	err := c.conn.Close()
	if errors.Is(err, net.ErrClosed) {
		return nil // already closed by fail
	}
	return err
}

// returns the offset of the first payload.
// after an error the payloads may still have been written, so retrying can duplicate them
func (c *Client) Produce(payloads [][]byte) (int, error) {
	var body []byte
	for _, payload := range payloads {
		body = record.Append(body, payload)
	}

	res, err := c.roundTrip(protocol.Produce, body)
	if err != nil {
		return 0, err
	}
	produced, err := protocol.DecodeProduceResponse(res.Body)
	if err != nil {
		return 0, err
	}
	return int(produced.BaseOffset), nil
}

// returns payloads starting at offset, none if it's caught up. the next fetch starts at offset + len(payloads).
// if a record is corrupt, the payloads before it are returned with the error
func (c *Client) Fetch(offset, maxBytes int) (payloads [][]byte, highWatermark int, err error) {
	if maxBytes < 0 {
		return nil, 0, fmt.Errorf("maxBytes (%d) can't be negative", maxBytes)
	}
	maxBytes = min(maxBytes, protocol.MaxFetchRecordBytes)

	req := protocol.FetchRequest{
		Offset:   uint64(offset),
		MaxBytes: uint32(maxBytes),
	}
	res, err := c.roundTrip(protocol.Fetch, req.Encode())
	if err != nil {
		return nil, 0, err
	}
	fetched, err := protocol.DecodeFetchResponse(res.Body)
	if err != nil {
		return nil, 0, err
	}
	if fetched.BaseOffset != req.Offset {
		return nil, 0, fmt.Errorf("response starts at offset %d, want %d", fetched.BaseOffset, req.Offset)
	}
	highWatermark = int(fetched.HighWatermark)

	records := fetched.Records
	for len(records) > 0 {
		payload, rest, err := record.Decode(records)
		if errors.Is(err, record.ErrIncomplete) && len(payloads) > 0 {
			break // cut short by maxBytes
		}
		if err != nil {
			return payloads, highWatermark, fmt.Errorf("record at offset %d: %w", offset+len(payloads), err)
		}
		payloads = append(payloads, payload)
		records = rest
	}
	return payloads, highWatermark, nil
}

// sends one request and waits for its response
func (c *Client) roundTrip(requestType protocol.RequestType, body []byte) (protocol.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.broken != nil {
		return protocol.Response{}, c.broken
	}

	req := protocol.Request{
		Type:          requestType,
		Version:       protocol.CurrentVersion,
		CorrelationID: c.nextID,
		Body:          body,
	}
	c.nextID++

	if c.timeout > 0 {
		deadline := time.Now().Add(c.timeout)
		if err := c.conn.SetDeadline(deadline); err != nil {
			return c.fail(err)
		}
	}

	err := protocol.WriteRequest(c.conn, req)
	if errors.Is(err, protocol.ErrInvalidFrameSize) {
		return protocol.Response{}, err // nothing was sent
	}
	if err != nil {
		return c.fail(err)
	}

	res, err := protocol.ReadResponse(c.conn)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF // we were still waiting for a response
	}
	if err != nil {
		return c.fail(err)
	}
	if res.CorrelationID != req.CorrelationID {
		return c.fail(fmt.Errorf("correlation ID is %d, want %d", res.CorrelationID, req.CorrelationID))
	}
	if res.Error != protocol.ErrorNone {
		return protocol.Response{}, BrokerError{Code: res.Error}
	}
	return res, nil
}

// every later request returns this error too
func (c *Client) fail(err error) (protocol.Response, error) {
	c.broken = fmt.Errorf("connection failed: %w", err)
	c.conn.Close()
	return protocol.Response{}, c.broken
}

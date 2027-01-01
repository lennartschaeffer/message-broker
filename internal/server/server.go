package server

import (
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"sync"
	"time"

	"message-broker/internal/protocol"
	"message-broker/internal/record"
	"message-broker/internal/storage"
)

const (
	acceptRetryDelay     = 100 * time.Millisecond
	shutdownWriteTimeout = 5 * time.Second
)

type Server struct {
	log       *storage.Log
	mu        sync.Mutex
	closed    bool
	listener  net.Listener
	conns     map[net.Conn]struct{}
	connsDone sync.WaitGroup
}

// the largest payload whose record still fits in a fetch response
const maxFetchablePayloadBytes = protocol.MaxFetchRecordBytes - record.HeaderBytes

// returns an error if the log accepts payloads that are too large to fetch
func New(log *storage.Log) (*Server, error) {
	if log.MaxPayloadBytes() > maxFetchablePayloadBytes {
		return nil, fmt.Errorf("MaxPayloadBytes (%d) is too large to fetch, must be at most %d", log.MaxPayloadBytes(), maxFetchablePayloadBytes)
	}
	return &Server{log: log, conns: make(map[net.Conn]struct{})}, nil
}

// accepts connections until the listener is closed, then returns net.ErrClosed
func (s *Server) Serve(listener net.Listener) error {
	if !s.setListener(listener) {
		listener.Close()
		return net.ErrClosed
	}
	for {
		conn, err := listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return err
		}
		if err != nil {
			log.Printf("error accepting connection: %v", err)
			time.Sleep(acceptRetryDelay)
			continue
		}
		if !s.addConn(conn) {
			conn.Close()
			continue
		}
		go s.serveConn(conn)
	}
}

// lets requests that were already read finish, then closes every connection.
// call it before closing the log
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.connsDone.Wait()
		return nil
	}
	s.closed = true

	var err error
	if s.listener != nil {
		err = s.listener.Close()
	}
	now := time.Now()
	for conn := range s.conns {
		conn.SetReadDeadline(now) // wakes up connections waiting for a request
		conn.SetWriteDeadline(now.Add(shutdownWriteTimeout))
	}
	s.mu.Unlock()

	s.connsDone.Wait()
	return err
}

// returns false if the server is closed
func (s *Server) setListener(listener net.Listener) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.listener = listener
	return true
}

// returns false if the server is closed
func (s *Server) addConn(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.conns[conn] = struct{}{} // set in Go, empty struct takes 0 bytes
	s.connsDone.Add(1)
	return true
}

func (s *Server) removeConn(conn net.Conn) {
	conn.Close()
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
	s.connsDone.Done()
}

// answers one client's requests in order, until it disconnects or the server closes
func (s *Server) serveConn(conn net.Conn) {
	defer s.removeConn(conn)
	for {
		req, err := protocol.ReadRequest(conn)
		if err != nil {
			// only Close sets a deadline
			shuttingDown := errors.Is(err, os.ErrDeadlineExceeded)
			if !errors.Is(err, io.EOF) && !shuttingDown {
				log.Printf("error occured reading req: %s", err)
			}
			break
		}
		res := s.handle(req)
		if err := protocol.WriteResponse(conn, res); err != nil {
			log.Printf("error writing response: %v", err)
			break
		}
	}
}

func (s *Server) handle(req protocol.Request) protocol.Response {
	var body []byte
	var code protocol.ErrorCode

	switch {
	case req.Version != protocol.CurrentVersion:
		code = protocol.ErrorUnsupportedVersion
	case req.Type == protocol.Produce:
		body, code = s.handleProduce(req.Body)
	case req.Type == protocol.Fetch:
		body, code = s.handleFetch(req.Body)
	default:
		code = protocol.ErrorUnknownRequestType
	}

	return protocol.Response{CorrelationID: req.CorrelationID, Error: code, Body: body}
}

// returns an encoded ProduceResponse, or an error code and no body
func (s *Server) handleProduce(body []byte) ([]byte, protocol.ErrorCode) {
	var batch [][]byte
	for len(body) > 0 {
		payload, rest, err := record.Decode(body)
		if err != nil {
			return nil, protocol.ErrorInvalidRequest
		}
		batch = append(batch, payload)
		body = rest
	}
	firstOffset, err := s.log.AppendBatch(batch)
	if err != nil {
		if errors.Is(err, storage.ErrBatchTooLarge) || errors.Is(err, storage.ErrEmptyBatch) || errors.Is(err, storage.ErrPayloadTooLarge) {
			return nil, protocol.ErrorInvalidRequest
		}
		log.Printf("error appending batch: %v", err)
		return nil, protocol.ErrorInternal
	}
	// encode the base offset
	response := protocol.ProduceResponse{BaseOffset: uint64(firstOffset)}
	return response.Encode(), protocol.ErrorNone
}

// returns an encoded FetchResponse, or an error code and no body
func (s *Server) handleFetch(body []byte) ([]byte, protocol.ErrorCode) {
	req, err := protocol.DecodeFetchRequest(body)
	if err != nil {
		return nil, protocol.ErrorInvalidRequest
	}
	if req.Offset > math.MaxInt { // would turn negative as an int
		return nil, protocol.ErrorOffsetOutOfRange
	}

	maxBytes := min(int(req.MaxBytes), protocol.MaxFetchRecordBytes)
	records, highWatermark, err := s.log.ReadBatch(int(req.Offset), maxBytes)
	if errors.Is(err, storage.ErrOffsetNotFound) {
		return nil, protocol.ErrorOffsetOutOfRange
	}
	if err != nil {
		log.Printf("error reading batch at offset %d: %v", req.Offset, err)
		return nil, protocol.ErrorInternal
	}

	response := protocol.FetchResponse{
		BaseOffset:    req.Offset,
		HighWatermark: uint64(highWatermark),
		Records:       records,
	}
	return response.Encode(), protocol.ErrorNone
}

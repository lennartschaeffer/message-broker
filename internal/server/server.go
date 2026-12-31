package server

import (
	"errors"
	"io"
	"log"
	"net"

	"message-broker/internal/protocol"
	"message-broker/internal/record"
	"message-broker/internal/storage"
)

type Server struct {
	log *storage.Log
}

func New(log *storage.Log) *Server {
	return &Server{log: log}
}

// accepts connections until the listener is closed
func (s *Server) Serve(listener net.Listener) error {
	// TODO: accept a connection, start serveConn in a goroutine, repeat
	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		go s.serveConn(conn)
	}
}

// answers one client's requests in order, until it disconnects
func (s *Server) serveConn(conn net.Conn) {
	defer conn.Close()
	for {
		// read a request, pass it to handle, write the response, repeat
		req, err := protocol.ReadRequest(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Printf("error occured reading req: %s", err)
			}
			break
		}
		res := s.handle(req)
		if err := protocol.WriteResponse(conn, res); err != nil {
			break
		}
	}
}

func (s *Server) handle(req protocol.Request) protocol.Response {
	var body []byte
	var code protocol.ErrorCode

	switch req.Type {
	case protocol.Produce:
		body, code = s.handleProduce(req.Body)
	default:
		code = protocol.ErrorUnknownRequestType
	}

	return protocol.Response{CorrelationID: req.CorrelationID, Error: code, Body: body}
}

// returns an encoded ProduceResponse, or an error code and no body
func (s *Server) handleProduce(body []byte) ([]byte, protocol.ErrorCode) {
	var batch [][]byte
	for len(body) > 0{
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
		} else {
			return nil, protocol.ErrorInternal
		}
	}
	// encode the base offset
	response := protocol.ProduceResponse{BaseOffset: uint64(firstOffset)}
	return response.Encode(), protocol.ErrorNone
}

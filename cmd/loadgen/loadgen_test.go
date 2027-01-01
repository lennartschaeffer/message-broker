package main

import (
	"errors"
	"net"
	"testing"
	"time"

	"message-broker/internal/client"
	"message-broker/internal/protocol"
	"message-broker/internal/server"
	"message-broker/internal/storage"
)

const maxPayloadBytes = 1 << 10

func startBroker(t *testing.T) (addr string, log *storage.Log) {
	t.Helper()
	log, err := storage.Open(t.TempDir(), storage.Config{
		MaxPayloadBytes:    maxPayloadBytes,
		MaxSegmentBytes:    1 << 20,
		MaxLogBytes:        1 << 30,
		IndexIntervalBytes: 4 << 10,
		FsyncPolicy:        storage.FsyncNone,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { log.Close() })

	srv, err := server.New(log)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { srv.Close() })
	go srv.Serve(listener)
	return listener.Addr().String(), log
}

func runLoad(t *testing.T, addr string, conns int, payloads [][]byte, warmup, duration time.Duration) result {
	t.Helper()
	clients, err := dialAll(addr, conns)
	if err != nil {
		t.Fatalf("dialAll: %v", err)
	}
	defer closeAll(clients)

	warmupEnd := time.Now().Add(warmup)
	end := warmupEnd.Add(duration)
	return combine(runWorkers(clients, payloads, warmupEnd, end))
}

func recordsInLog(t *testing.T, log *storage.Log) int {
	t.Helper()
	_, highWatermark, err := log.ReadBatch(0, 1)
	if err != nil {
		t.Fatalf("ReadBatch: %v", err)
	}
	return highWatermark
}

func wantInvalidRequest(t *testing.T, err error) {
	t.Helper()
	var brokerErr client.BrokerError
	if !errors.As(err, &brokerErr) {
		t.Fatalf("error = %v, want a BrokerError", err)
	}
	if brokerErr.Code != protocol.ErrorInvalidRequest {
		t.Errorf("code = %d, want %d", brokerErr.Code, protocol.ErrorInvalidRequest)
	}
}

func TestRequestsMatchLog(t *testing.T) {
	addr, log := startBroker(t)
	const recordsPerRequest = 3
	payloads := makePayloads(recordsPerRequest, 100)

	res := runLoad(t, addr, 4, payloads, 0, 100*time.Millisecond)

	if res.err != nil || res.errors != 0 {
		t.Fatalf("errors = %d, err = %v, want none", res.errors, res.err)
	}
	if res.requests == 0 {
		t.Fatal("no requests succeeded")
	}
	if got, want := recordsInLog(t, log), res.requests*recordsPerRequest; got != want {
		t.Errorf("log has %d records, want %d", got, want)
	}
	if got := res.latencies.TotalCount(); got != int64(res.requests) {
		t.Errorf("recorded %d latencies, want %d", got, res.requests)
	}
}

func TestOversizedRecords(t *testing.T) {
	addr, log := startBroker(t)
	payloads := makePayloads(1, maxPayloadBytes+1)

	res := runLoad(t, addr, 1, payloads, 0, 100*time.Millisecond)

	wantInvalidRequest(t, res.err)
	if res.requests != 0 {
		t.Errorf("requests = %d, want 0", res.requests)
	}
	if res.errors < 2 {
		t.Errorf("errors = %d, want the worker to carry on after the first", res.errors)
	}
	if got := recordsInLog(t, log); got != 0 {
		t.Errorf("log has %d records, want 0", got)
	}
}

func TestRunReturnsRequestErrors(t *testing.T) {
	addr, _ := startBroker(t)
	err := run(config{
		addr:       addr,
		conns:      2,
		recordSize: maxPayloadBytes + 1,
		records:    1,
		duration:   50 * time.Millisecond,
	})
	wantInvalidRequest(t, err)
}

func TestWarmupIsNotReported(t *testing.T) {
	addr, log := startBroker(t)
	payloads := makePayloads(1, 100)

	res := runLoad(t, addr, 1, payloads, 100*time.Millisecond, 100*time.Millisecond)

	if res.err != nil {
		t.Fatalf("err = %v, want none", res.err)
	}
	if res.requests == 0 {
		t.Fatal("no requests were reported")
	}
	if got := recordsInLog(t, log); got <= res.requests {
		t.Errorf("log has %d records, want more than the %d reported", got, res.requests)
	}
}

func TestRejectedDuringWarmup(t *testing.T) {
	addr, _ := startBroker(t)
	payloads := makePayloads(1, maxPayloadBytes+1)

	start := time.Now()
	res := runLoad(t, addr, 1, payloads, 5*time.Second, time.Second)

	wantInvalidRequest(t, res.err)
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("took %s, want the worker to stop at the first error", elapsed)
	}
}

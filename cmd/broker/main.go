package main

import (
	"context"
	"errors"
	"fmt"
	"message-broker/internal/server"
	"message-broker/internal/storage"
	"net"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "broker:", err)
		os.Exit(1)
	}
}

// runs the broker until it is interrupted
func run() (err error) {
	logConfig := storage.Config{
		MaxPayloadBytes:    1 << 20,
		MaxSegmentBytes:    64 << 20,
		MaxLogBytes:        1 << 30,
		IndexIntervalBytes: 4 << 10,
		FsyncPolicy:        storage.FsyncBatch,
	}
	log, err := storage.Open("lg", logConfig)
	if err != nil {
		return fmt.Errorf("opening the log: %w", err)
	}
	defer func() {
		if closeErr := log.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("closing the log: %w", closeErr))
		}
	}()

	server, err := server.New(log)
	if err != nil {
		return fmt.Errorf("creating the server: %w", err)
	}
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		return fmt.Errorf("starting tcp server: %w", err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Println("started tcp server!")

	go server.Serve(listener)

	<-ctx.Done() // wait for ctrl C
	if err := server.Close(); err != nil {
		return fmt.Errorf("closing the server: %w", err)
	}
	return nil
}

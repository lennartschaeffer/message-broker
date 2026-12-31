package main

import (
	"context"
	"fmt"
	"message-broker/internal/server"
	"message-broker/internal/storage"
	"net"
	"os"
	"os/signal"
	"syscall"
)

func main(){
	logConfig := storage.Config{
		MaxPayloadBytes:    1 << 20,
		MaxSegmentBytes:    64 << 20,
		MaxLogBytes:        1 << 30,
		IndexIntervalBytes: 4 << 10,
		FsyncPolicy:        storage.FsyncBatch,
	}
	log, err := storage.Open("lg", logConfig)
	if err != nil {
		fmt.Println("Error occured opening the log: ", err)
		return
	}
	server := server.New(log)
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		fmt.Println("Error occured starting tcp server: ", err)
		if logCloseErr := log.Close(); logCloseErr != nil {
			fmt.Println("Error occured closing the log: ", logCloseErr)
		}
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go server.Serve(listener)

	<-ctx.Done() // wait for ctrl C
	if serverCloseErr := server.Close(); serverCloseErr != nil {
		fmt.Println("Error occured closing the server: ", serverCloseErr)
	}
	if logCloseErr := log.Close(); logCloseErr != nil {
		fmt.Println("Error occured closing the log: ", logCloseErr)
	}
}

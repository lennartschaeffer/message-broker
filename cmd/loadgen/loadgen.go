package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"message-broker/internal/client"
)

const requestTimeout = 10 * time.Second

type result struct {
	requests  int // successful only
	errors    int
	latencies []time.Duration
	err       error // what stopped the worker early, if anything
}

type config struct {
	addr       string
	conns      int
	recordSize int
	records    int // per request
	duration   time.Duration
	warmup     time.Duration
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := parseFlags()
	if err := cfg.validate(); err != nil {
		return err
	}

	clients, err := dialAll(cfg.addr, cfg.conns)
	if err != nil {
		return fmt.Errorf("connecting to the broker: %w", err)
	}
	defer closeAll(clients)

	payloads := makePayloads(cfg.records, cfg.recordSize)
	end := time.Now().Add(cfg.duration)
	results := runWorkers(clients, payloads, end)
	res := combine(results)

	fmt.Printf("requests: %d, errors: %d\n", res.requests, res.errors)
	if len(res.latencies) > 0 {
		var total time.Duration
		for _, d := range res.latencies {
			total += d
		}
		avg := total / time.Duration(len(res.latencies))
		fmt.Println("average latency:", avg)
	}
	return res.err
}

// on error, closes the clients it already opened
func dialAll(addr string, conns int) ([]*client.Client, error) {
	var clients []*client.Client
	for range conns {
		c, err := client.Dial(addr, 0)
		if err != nil {
			closeAll(clients)
			return nil, err
		}
		clients = append(clients, c)
	}
	return clients, nil
}

func closeAll(clients []*client.Client) {
	for _, c := range clients {
		c.Close()
	}
}

// runs one worker per client and waits for all of them
func runWorkers(clients []*client.Client, payloads [][]byte, end time.Time) []result {
	results := make([]result, len(clients))
	// TODO
	var wg sync.WaitGroup
	for i, cl := range clients {
		wg.Go(func() {
			// runs in its own goroutine
			res := runWorker(cl, payloads, end)
			results[i] = res
		})
	}
	wg.Wait()
	return results
}

func combine(results []result) result {
	var total result
	for _, res := range results {
		total.requests += res.requests
		total.errors += res.errors
		total.latencies = append(total.latencies, res.latencies...)
		if total.err == nil {
			total.err = res.err
		}
	}
	return total
}

func parseFlags() config {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", "localhost:8080", "broker address")
	flag.IntVar(&cfg.conns, "conns", 1, "number of connections")
	flag.IntVar(&cfg.recordSize, "size", 1024, "size of each record in bytes")
	flag.IntVar(&cfg.records, "records", 1, "records per request")
	flag.DurationVar(&cfg.duration, "duration", 10*time.Second, "how long to measure for, after the warmup")
	flag.DurationVar(&cfg.warmup, "warmup", 0, "how long to send requests before measuring")
	flag.Parse()
	return cfg
}

func (cfg config) validate() error {
	if cfg.conns <= 0 {
		return fmt.Errorf("-conns must be positive, got %d", cfg.conns)
	}
	if cfg.recordSize <= 0 {
		return fmt.Errorf("-size must be positive, got %d", cfg.recordSize)
	}
	if cfg.records <= 0 {
		return fmt.Errorf("-records must be positive, got %d", cfg.records)
	}
	if cfg.duration <= 0 {
		return fmt.Errorf("-duration must be positive, got %s", cfg.duration)
	}
	if cfg.warmup < 0 {
		return fmt.Errorf("-warmup can't be negative, got %s", cfg.warmup)
	}
	return nil
}

func makePayloads(records, size int) [][]byte {
	var res [][]byte
	for range records {
		res = append(res, make([]byte, size))
	}
	return res
}

// sends one request at a time until end
func runWorker(c *client.Client, payloads [][]byte, end time.Time) result {
	var res result
	for {
		startTime := time.Now()
		if startTime.After(end) {
			break
		}
		_, err := c.Produce(payloads)
		timeTaken := time.Since(startTime)
		if err != nil {
			if errors.As(err, &client.BrokerError{}) {
				res.errors++
				continue
			} else {
				res.errors++
				res.err = err
				return res
			}

		}
		res.requests++
		res.latencies = append(res.latencies, timeTaken)
	}
	return res
}

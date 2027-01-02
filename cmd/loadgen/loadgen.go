package main

import (
	"errors"
	"flag"
	"fmt"
	"message-broker/internal/client"
	"os"
	"sync"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
)

const (
	requestTimeout     = 10 * time.Second
	minLatency         = time.Microsecond
	maxLatency         = time.Hour // includes time spent behind schedule
	significantFigures = 3
)

type result struct {
	requests  int // successful only
	errors    int
	latencies *hdrhistogram.Histogram // in nanoseconds
	err       error                   // the first BrokerError, and what stopped the worker early
}

func newHistogram() *hdrhistogram.Histogram {
	return hdrhistogram.New(int64(minLatency), int64(maxLatency), significantFigures)
}

type config struct {
	addr       string
	conns      int
	recordSize int
	records    int // per request
	rate       int // requests per second over all connections, 0 for no limit
	duration   time.Duration
	warmup     time.Duration
}

func main() {
	if err := run(parseFlags()); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

// returns an error if any request failed
func run(cfg config) error {
	if err := cfg.validate(); err != nil {
		return err
	}

	clients, err := dialAll(cfg.addr, cfg.conns)
	if err != nil {
		return fmt.Errorf("connecting to the broker: %w", err)
	}
	defer closeAll(clients)

	fmt.Printf("addr: %s, conns: %d, size: %d bytes, records per request: %d, rate: %d, duration: %s, warmup: %s\n",
		cfg.addr, cfg.conns, cfg.recordSize, cfg.records, cfg.rate, cfg.duration, cfg.warmup)

	payloads := makePayloads(cfg.records, cfg.recordSize)
	warmupEnd := time.Now().Add(cfg.warmup)
	end := warmupEnd.Add(cfg.duration)
	results := runWorkers(clients, payloads, cfg.rate, warmupEnd, end)
	elapsed := time.Since(warmupEnd)
	res := combine(results)

	fmt.Printf("requests: %d, errors: %d\n", res.requests, res.errors)
	if res.requests == 0 {
		return res.err
	}

	avg := time.Duration(res.latencies.Mean())
	fmt.Println("average latency:", avg)
	fmt.Println("p50 latency:", time.Duration(res.latencies.ValueAtPercentile(50.0)))
	fmt.Println("p99 latency:", time.Duration(res.latencies.ValueAtPercentile(99.0)))
	fmt.Println("p999 latency:", time.Duration(res.latencies.ValueAtPercentile(99.9)))
	fmt.Println("max latency:", time.Duration(res.latencies.Max()))

	messages := cfg.records * res.requests
	bytesSent := messages * cfg.recordSize
	secondsElapsed := elapsed.Seconds()
	msgsPerS := float64(messages) / secondsElapsed
	mbPerS := float64(bytesSent) / 1e6 / secondsElapsed
	if cfg.rate > 0 {
		achieved := float64(res.requests) / secondsElapsed
		fmt.Printf("requests/s: %.0f, target: %d\n", achieved, cfg.rate)
	}
	fmt.Println("messages sent:", messages)
	fmt.Printf("msgs/s: %.0f\n", msgsPerS)
	fmt.Printf("MB/s: %.2f\n", mbPerS)
	fmt.Printf("elapsed: %.2fs\n", secondsElapsed)
	return res.err
}

// on error, closes the clients it already opened
func dialAll(addr string, conns int) ([]*client.Client, error) {
	var clients []*client.Client
	for range conns {
		c, err := client.Dial(addr, requestTimeout)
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
func runWorkers(clients []*client.Client, payloads [][]byte, rate int, warmupEnd, end time.Time) []result {
	results := make([]result, len(clients))
	var interval, stagger time.Duration
	if rate > 0 {
		stagger = time.Second / time.Duration(rate)
		interval = time.Second * time.Duration(len(clients)) / time.Duration(rate)
	}
	start := time.Now()

	var wg sync.WaitGroup
	for i, cl := range clients {
		wg.Go(func() {
			// runs in its own goroutine
			workerStart := start.Add(time.Duration(i) * stagger)
			res := runWorker(cl, payloads, workerStart, interval, warmupEnd, end)
			results[i] = res
		})
	}
	wg.Wait()
	return results
}

func combine(results []result) result {
	total := result{latencies: newHistogram()}
	for _, res := range results {
		total.requests += res.requests
		total.errors += res.errors
		if dropped := total.latencies.Merge(res.latencies); dropped > 0 {
			total.err = errors.New("dropped latencies while merging")
		}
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
	flag.IntVar(&cfg.rate, "rate", 0, "target requests per second over all connections, 0 for as fast as possible")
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
	if cfg.rate < 0 {
		return fmt.Errorf("-rate can't be negative, got %d", cfg.rate)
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

// sends one request at a time until end, only recording those scheduled after the warmup.
// an interval of 0 means as fast as possible
func runWorker(c *client.Client, payloads [][]byte, start time.Time, interval time.Duration, warmupEnd, end time.Time) result {
	res := result{latencies: newHistogram()}
	for scheduled := start; !scheduled.After(end); scheduled = scheduled.Add(interval) {
		if interval > 0 {
			time.Sleep(time.Until(scheduled))
		} else {
			scheduled = time.Now()
		}
		if time.Now().After(end) {
			break
		}
		_, err := c.Produce(payloads)
		latency := time.Since(scheduled) // includes time spent behind schedule
		if scheduled.Before(warmupEnd) {
			if err != nil {
				res.err = fmt.Errorf("during warmup: %w", err)
				return res
			}
			continue
		}
		if err != nil {
			res.errors++
			if !errors.As(err, &client.BrokerError{}) {
				res.err = errors.Join(res.err, err)
				return res
			}
			if res.err == nil {
				res.err = err
			}
			continue
		}
		res.requests++
		if err := res.latencies.RecordValue(latency.Nanoseconds()); err != nil {
			res.err = errors.Join(res.err, err)
			return res
		}
	}
	return res
}

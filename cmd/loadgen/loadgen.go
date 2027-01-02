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
	rate       int // requests per second over all workers, 0 for no limit
	workers    int // per connection, they share its producer
	batch      int // most records in a producer's batch, 0 for no producer
	linger     time.Duration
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

	payloads := makePayloads(cfg.records, cfg.recordSize)
	senders := produceSenders(clients, payloads)
	if cfg.batch > 0 {
		producers, err := newProducers(clients, cfg)
		if err != nil {
			return fmt.Errorf("creating the producers: %w", err)
		}
		defer closeProducers(producers)
		senders = batchSenders(producers, cfg.workers, payloads[0])
	}

	fmt.Printf("addr: %s, conns: %d, size: %d bytes, records per request: %d, rate: %d, duration: %s, warmup: %s\n",
		cfg.addr, cfg.conns, cfg.recordSize, cfg.records, cfg.rate, cfg.duration, cfg.warmup)
	if cfg.batch > 0 {
		fmt.Printf("workers per conn: %d, batch: %d, linger: %s\n", cfg.workers, cfg.batch, cfg.linger)
	}

	warmupEnd := time.Now().Add(cfg.warmup)
	end := warmupEnd.Add(cfg.duration)
	results := runWorkers(senders, cfg.rate, warmupEnd, end)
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

func newProducers(clients []*client.Client, cfg config) ([]*client.Producer, error) {
	var producers []*client.Producer
	for _, c := range clients {
		p, err := client.NewProducer(c, client.ProducerConfig{
			MaxBatchRecords: cfg.batch,
			MaxRecordBytes:  cfg.recordSize,
			Linger:          cfg.linger,
		})
		if err != nil {
			closeProducers(producers)
			return nil, err
		}
		producers = append(producers, p)
	}
	return producers, nil
}

func closeProducers(producers []*client.Producer) {
	for _, p := range producers {
		p.Close()
	}
}

// sends one request and waits for the reply
type sender func() error

// one per client
func produceSenders(clients []*client.Client, payloads [][]byte) []sender {
	var senders []sender
	for _, c := range clients {
		senders = append(senders, func() error {
			_, err := c.Produce(payloads)
			return err
		})
	}
	return senders
}

// one per worker, those on the same connection share its producer
func batchSenders(producers []*client.Producer, workersPerConn int, payload []byte) []sender {
	var senders []sender
	for _, p := range producers {
		for range workersPerConn {
			senders = append(senders, func() error {
				_, err := p.Send(payload)
				return err
			})
		}
	}
	return senders
}

// runs one worker per sender and waits for all of them
func runWorkers(senders []sender, rate int, warmupEnd, end time.Time) []result {
	results := make([]result, len(senders))
	var interval, stagger time.Duration
	if rate > 0 {
		stagger = time.Second / time.Duration(rate)
		interval = time.Second * time.Duration(len(senders)) / time.Duration(rate)
	}
	start := time.Now()

	var wg sync.WaitGroup
	for i, send := range senders {
		wg.Go(func() {
			// runs in its own goroutine
			workerStart := start.Add(time.Duration(i) * stagger)
			res := runWorker(send, workerStart, interval, warmupEnd, end)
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
	flag.IntVar(&cfg.rate, "rate", 0, "target requests per second over all workers, 0 for as fast as possible")
	flag.IntVar(&cfg.workers, "workers", 1, "workers per connection, more than 1 needs -batch")
	flag.IntVar(&cfg.batch, "batch", 0, "send through a batching producer, with at most this many records per batch")
	flag.DurationVar(&cfg.linger, "linger", 0, "how long a batch waits for more records, needs -batch")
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
	if cfg.workers <= 0 {
		return fmt.Errorf("-workers must be positive, got %d", cfg.workers)
	}
	if cfg.batch < 0 {
		return fmt.Errorf("-batch can't be negative, got %d", cfg.batch)
	}
	if cfg.linger < 0 {
		return fmt.Errorf("-linger can't be negative, got %s", cfg.linger)
	}
	if cfg.batch == 0 && (cfg.workers > 1 || cfg.linger > 0) {
		return errors.New("-workers and -linger need -batch")
	}
	if cfg.batch > 0 && cfg.records > 1 {
		return errors.New("-records can't be used with -batch, each worker sends one record at a time")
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
func runWorker(send sender, start time.Time, interval time.Duration, warmupEnd, end time.Time) result {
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
		err := send()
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

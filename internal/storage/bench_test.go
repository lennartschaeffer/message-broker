package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// a record as it's stored in the log: [crc checksum] [length] [payload]
func frame(payload []byte) []byte {
	body := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
	body = append(body, payload...)
	return slices.Concat(binary.BigEndian.AppendUint32(nil, crc32.ChecksumIEEE(body)), body)
}

// appends of 1 KiB records with each fsync policy, from several concurrent writers, who each wait
// for their append to return before sending the next. with FsyncBatch, more writers means more
// records sharing each fsync.
// none is so much faster that it needs more iterations to measure, but the segment only fits ~65000:
// go test -run '^$' -bench Append/fsync=batch -benchtime 1000x -count 5
// go test -run '^$' -bench Append/fsync=none -benchtime 60000x -count 5
func BenchmarkAppend(b *testing.B) {
	b.Run("fsync=batch", func(b *testing.B) { benchmarkAppend(b, FsyncBatch) })
	b.Run("fsync=none", func(b *testing.B) { benchmarkAppend(b, FsyncNone) })
}

func benchmarkAppend(b *testing.B, policy FsyncPolicy) {
	const recordBytes = 1024
	data := make([]byte, recordBytes)
	for i := range data {
		data[i] = byte(i)
	}

	for _, writers := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			// large enough that the log doesn't roll, so only the append itself is measured
			cfg := Config{MaxPayloadBytes: recordBytes, MaxSegmentBytes: 64 << 20, MaxLogBytes: noLimit, IndexIntervalBytes: 4096, FsyncPolicy: policy}
			l, err := Open(b.TempDir(), cfg)
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()

			var next atomic.Int64
			latencies := make([]time.Duration, b.N) // includes waiting for the other writers

			b.SetBytes(recordBytes)
			b.ResetTimer()
			var wg sync.WaitGroup
			for range writers {
				wg.Go(func() {
					for {
						i := int(next.Add(1)) - 1
						if i >= b.N {
							return
						}
						start := time.Now()
						_, err := l.Append(data)
						latencies[i] = time.Since(start)
						if err != nil {
							b.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			b.StopTimer()

			if len(l.segments) != 1 {
				b.Fatalf("log rolled to %d segments, lower -benchtime", len(l.segments))
			}
			slices.Sort(latencies)
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "appends/s")
			b.ReportMetric(latencies[b.N/2].Seconds()*1000, "p50-ms")
			b.ReportMetric(latencies[b.N*99/100].Seconds()*1000, "p99-ms")
		})
	}
}

// random lookups in one 1 MiB segment, with different index intervals.
// run with: go test -run '^$' -bench IndexInterval
func BenchmarkIndexInterval(b *testing.B) {
	const segmentSize = 1 << 20

	// written directly, since Append syncs every record and would take minutes
	var data []byte
	records := 0
	for {
		f := frame(randomRecord(records))
		if len(data)+len(f) > segmentSize {
			break
		}
		data = append(data, f...)
		records++
	}

	for _, interval := range []int{64, 256, 1024, 4096} {
		b.Run(fmt.Sprintf("%dB", interval), func(b *testing.B) {
			cfg := Config{MaxPayloadBytes: maxRandomPayload, MaxSegmentBytes: segmentSize, MaxLogBytes: noLimit, IndexIntervalBytes: interval}
			l, err := Open(b.TempDir(), cfg)
			if err != nil {
				b.Fatal(err)
			}
			path := l.segmentPath(0)
			if err := l.Close(); err != nil {
				b.Fatal(err)
			}
			if err := os.WriteFile(path, data, 0644); err != nil {
				b.Fatal(err)
			}
			// opening rebuilds the index of the last segment, with this interval
			l, err = Open(l.dir, cfg)
			if err != nil {
				b.Fatal(err)
			}
			defer l.Close()
			if got := l.nextOffset(); got != records {
				b.Fatalf("log has %d records, want %d", got, records)
			}

			r := rand.New(rand.NewPCG(1, 2)) // same lookups for every interval
			for b.Loop() {
				if _, err := l.Read(r.IntN(records)); err != nil {
					b.Fatal(err)
				}
			}

			// the file is preallocated, so count the real entries. this is the size once sealed
			entries := l.activeSegment().indexEntries
			b.ReportMetric(float64(entries*indexEntrySize), "index-bytes")
			b.ReportMetric(float64(records)/float64(entries), "records/entry")
		})
	}
}

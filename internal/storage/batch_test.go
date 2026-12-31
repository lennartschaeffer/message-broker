package storage

import (
	"errors"
	"sync"
	"testing"
)

// payloads for the offsets [from, to)
func payloads(from, to int) [][]byte {
	var batch [][]byte
	for offset := from; offset < to; offset++ {
		batch = append(batch, payload(offset))
	}
	return batch
}

func appendBatch(t *testing.T, l *Log, from, to int) {
	t.Helper()
	got, err := l.AppendBatch(payloads(from, to))
	if err != nil {
		t.Fatalf("AppendBatch [%d, %d): %v", from, to, err)
	}
	if got != from {
		t.Fatalf("AppendBatch returned offset %d, want %d", got, from)
	}
}

func TestAppendBatch(t *testing.T) {
	cfg := testConfig(noLimit)
	cfg.MaxSegmentBytes = 10 * recordSize
	l := mustOpenConfig(t, t.TempDir(), cfg)

	appendBatch(t, l, 0, 4)
	appendRecords(t, l, 4, 5)
	appendBatch(t, l, 5, 8)
	checkLog(t, l, 0, 8)

	l = reopen(t, l)
	checkLog(t, l, 0, 8)
	appendBatch(t, l, 8, 10) // fills the segment exactly
	if len(l.segments) != 1 {
		t.Errorf("got %d segments, want 1", len(l.segments))
	}
	checkLog(t, l, 0, 10)
}

// part of the batch would still fit in the old segment, but all of it has to go in the new one
func TestAppendBatchIsNotSplit(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, l, 0, 1)
	appendBatch(t, l, 1, 1+recordsPerSegment)

	if len(l.segments) != 2 || l.segments[1].baseOffset != 1 {
		t.Errorf("got %d segments, want 2 with the second starting at offset 1", len(l.segments))
	}
	checkLog(t, l, 0, 1+recordsPerSegment)
}

func TestAppendBatchRejects(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)

	if _, err := l.AppendBatch(nil); !errors.Is(err, ErrEmptyBatch) {
		t.Errorf("empty batch: err = %v, want ErrEmptyBatch", err)
	}
	if _, err := l.AppendBatch(payloads(0, recordsPerSegment+1)); !errors.Is(err, ErrBatchTooLarge) {
		t.Errorf("batch over MaxSegmentBytes: err = %v, want ErrBatchTooLarge", err)
	}
	// one bad record rejects the whole batch
	if _, err := l.AppendBatch([][]byte{payload(0), make([]byte, payloadSize+1)}); err == nil {
		t.Error("AppendBatch accepted a payload over MaxPayloadBytes")
	}

	// none of them may use up an offset or fail the log
	appendBatch(t, l, 0, 2)
	checkLog(t, l, 0, 2)
}

// run with -race. batches of different sizes are grouped into the same flush,
// and each one still has to get consecutive offsets of its own
func TestConcurrentAppendBatch(t *testing.T) {
	cfg := testConfig(noLimit)
	cfg.MaxSegmentBytes = 20 * recordSize
	l := mustOpenConfig(t, t.TempDir(), cfg)
	const writers = 8
	const batches = 20

	var mu sync.Mutex
	stored := map[int][]byte{} // what was appended at each offset

	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for i := range batches {
				first := w*10000 + i*100
				batch := payloads(first, first+1+(w+i)%5)
				baseOffset, err := l.AppendBatch(batch)
				if err != nil {
					t.Errorf("AppendBatch: %v", err)
					return
				}
				mu.Lock()
				for j, p := range batch {
					if _, ok := stored[baseOffset+j]; ok {
						t.Errorf("offset %d was returned twice", baseOffset+j)
					}
					stored[baseOffset+j] = p
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	record := func(offset int) []byte { return stored[offset] }
	checkLogFunc(t, l, 0, len(stored), record)
	l = reopen(t, l)
	checkLogFunc(t, l, 0, len(stored), record)
}

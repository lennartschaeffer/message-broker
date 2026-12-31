package storage

import (
	"bytes"
	"errors"
	"sync"
	"testing"

	"message-broker/internal/record"
)

// decodes the whole records in a batch, ignoring one that's cut short at the end
func decodeBatch(t *testing.T, batch []byte) [][]byte {
	t.Helper()
	var payloads [][]byte
	for len(batch) > 0 {
		payload, rest, err := record.Decode(batch)
		if errors.Is(err, record.ErrIncomplete) {
			break
		}
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		payloads = append(payloads, payload)
		batch = rest
	}
	return payloads
}

// reads [from, to) the way a consumer does, continuing after the last whole record
func consume(t *testing.T, l *Log, from, to, maxBytes int, want func(offset int) []byte) {
	t.Helper()
	for offset := from; offset < to; {
		batch, _, err := l.ReadBatch(offset, maxBytes)
		if err != nil {
			t.Fatalf("ReadBatch(%d, %d): %v", offset, maxBytes, err)
		}
		payloads := decodeBatch(t, batch)
		if len(payloads) == 0 {
			t.Fatalf("ReadBatch(%d, %d) has no whole record", offset, maxBytes)
		}
		firstRecordBytes := headerSize + len(payloads[0])
		if len(batch) > max(maxBytes, firstRecordBytes) {
			t.Fatalf("ReadBatch(%d, %d) returned %d bytes", offset, maxBytes, len(batch))
		}
		for _, got := range payloads {
			if !bytes.Equal(got, want(offset)) {
				t.Fatalf("offset %d = %q, want %q", offset, got, want(offset))
			}
			offset++
		}
	}
}

func TestReadBatch(t *testing.T) {
	l := mustOpenConfig(t, t.TempDir(), sparseConfig(noLimit))
	appendRecordsFunc(t, l, 0, 500, randomRecord)

	for _, maxBytes := range []int{0, 1, 60, 300, 1 << 20} {
		consume(t, l, 0, 500, maxBytes, randomRecord)
	}
	l = reopen(t, l)
	consume(t, l, 0, 500, 300, randomRecord)
}

func TestReadBatchSizes(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, l, 0, recordsPerSegment+1)

	tests := []struct {
		name                       string
		offset, maxBytes, wantSize int
	}{
		{"first record larger than maxBytes", 0, 1, recordSize},
		{"ends partway through a record", 0, recordSize + 1, recordSize + 1},
		{"stops at the end of the segment", 1, 1000, segmentBytes - recordSize},
		{"next segment", recordsPerSegment, 1000, recordSize},
		{"caught up", recordsPerSegment + 1, 1000, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			batch, highWatermark, err := l.ReadBatch(tt.offset, tt.maxBytes)
			if err != nil {
				t.Fatalf("ReadBatch: %v", err)
			}
			if len(batch) != tt.wantSize {
				t.Errorf("got %d bytes, want %d", len(batch), tt.wantSize)
			}
			if highWatermark != recordsPerSegment+1 {
				t.Errorf("high watermark = %d, want %d", highWatermark, recordsPerSegment+1)
			}
		})
	}
}

func TestReadBatchOffsetNotFound(t *testing.T) {
	l := mustOpen(t, t.TempDir(), segmentBytes)
	appendRecords(t, l, 0, 10*recordsPerSegment)
	first := l.segments[0].baseOffset
	if first == 0 {
		t.Fatal("no segments were deleted")
	}

	for _, offset := range []int{-1, 0, first - 1, l.nextOffset() + 1} {
		if _, _, err := l.ReadBatch(offset, 100); !errors.Is(err, ErrOffsetNotFound) {
			t.Errorf("ReadBatch(%d) error = %v, want ErrOffsetNotFound", offset, err)
		}
	}
	consume(t, l, first, l.nextOffset(), 100, payload)
}

func TestReadBatchIgnoresUncommitted(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, l, 0, 1)
	uncommitted := record.Append(nil, payload(1))
	must(t, l.activeSegment().write(uncommitted))

	batch, highWatermark, err := l.ReadBatch(0, 1000)
	if err != nil || len(batch) != recordSize || highWatermark != 1 {
		t.Errorf("got %d bytes, high watermark %d, %v, want %d bytes, 1", len(batch), highWatermark, err, recordSize)
	}
	batch, _, err = l.ReadBatch(1, 1000)
	if err != nil || len(batch) != 0 {
		t.Errorf("at the high watermark: got %d bytes, %v, want none", len(batch), err)
	}
}

// run with -race
func TestReadBatchWhileAppending(t *testing.T) {
	cfg := sparseConfig(noLimit)
	cfg.FsyncPolicy = FsyncNone
	l := mustOpenConfig(t, t.TempDir(), cfg)

	var wg sync.WaitGroup
	wg.Go(func() {
		for offset := range 500 {
			if _, err := l.Append(randomRecord(offset)); err != nil {
				t.Errorf("Append: %v", err)
				return
			}
		}
	})
	defer wg.Wait()

	for offset := 0; offset < 500 && !t.Failed(); {
		_, highWatermark, err := l.ReadBatch(offset, 300)
		if err != nil {
			t.Fatalf("ReadBatch(%d): %v", offset, err)
		}
		consume(t, l, offset, highWatermark, 300, randomRecord)
		offset = highWatermark
	}
}

package storage

import (
	"errors"
	"io"
	"os"
	"testing"
	"testing/synctest"

	"message-broker/internal/record"
)

// after a failed write, sync or roll, what's on disk may not match what's in memory,
// so the log has to reject appends until it's reopened

// checks that appends are rejected and leave the active segment's file alone
func checkAppendsRejected(t *testing.T, l *Log) {
	t.Helper()
	path := l.segmentPath(l.activeSegment().baseOffset)
	before := fileSize(t, path)
	for range 3 {
		if _, err := l.Append(payload(0)); !errors.Is(err, ErrLogFailed) {
			t.Errorf("Append error = %v, want errLogFailed", err)
		}
	}
	if got := fileSize(t, path); got != before {
		t.Errorf("rejected appends changed the segment from %d to %d bytes", before, got)
	}
}

func checkReads(t *testing.T, l *Log, from, to int) {
	t.Helper()
	for offset := from; offset < to; offset++ {
		if got, err := l.Read(offset); err != nil || string(got) != string(payload(offset)) {
			t.Errorf("Read(%d) = %q, %v, want %q", offset, got, err, payload(offset))
		}
	}
}

func TestFailedWrite(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, l, 0, 1)

	// like a full disk: a few bytes of the record are written, then the write fails
	seg := l.activeSegment()
	writable := seg.log
	_, err := writable.Write([]byte("part"))
	must(t, err)
	readOnly, err := os.Open(writable.Name())
	must(t, err)
	seg.log = readOnly
	if _, err := l.Append(payload(1)); !errors.Is(err, ErrLogFailed) {
		t.Errorf("Append error = %v, want errLogFailed", err)
	}

	// writing works again, but the partial record is still in the file
	seg.log = writable
	must(t, readOnly.Close())
	checkAppendsRejected(t, l)
	checkReads(t, l, 0, 1)

	l = reopen(t, l)
	checkLog(t, l, 0, 1)
	appendRecords(t, l, 1, 5)
	checkLog(t, l, 0, 5)
}

// when a batch can't be written, every append in it has to fail, not just the first
func TestFailedBatchWrite(t *testing.T) {
	const batchSize = 5
	tests := []struct {
		name            string
		maxSegmentBytes int
		wantWritten     int // records in the failed write
	}{
		{"batch fits in the segment", 1000, batchSize},
		// the first record is already in the segment. the rest of the batch comes after the failure,
		// so it must be rejected without rolling
		{"batch needs a new segment", segmentBytes, recordsPerSegment - 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// synctest.Wait returns once every other goroutine is blocked, so we know when all appends
			// are waiting for the writer. that way they're always collected into one batch
			synctest.Test(t, func(t *testing.T) {
				cfg := testConfig(noLimit)
				cfg.MaxSegmentBytes = tt.maxSegmentBytes
				l := mustOpenConfig(t, t.TempDir(), cfg)

				// unlike in Append, done is unbuffered, so the writer is stuck until we receive the reply
				first := appendReq{frame: record.Append(nil, payload(0)), recordSizes: []int{recordSize}, done: make(chan result)}
				l.appendRequests <- first
				synctest.Wait() // otherwise the appends below could still join the first one's batch

				errs := make(chan error, batchSize)
				for i := range batchSize {
					go func() {
						_, err := l.Append(payload(i + 1))
						errs <- err
					}()
				}
				synctest.Wait()

				// a pipe accepts the write but can't be synced. it also lets us see what was written
				r, w, err := os.Pipe()
				must(t, err)
				defer r.Close()
				seg := l.activeSegment()
				file := seg.log
				seg.log = w

				if res := <-first.done; res.err != nil || res.offset != 0 {
					t.Fatalf("first append = %d, %v, want offset 0", res.offset, res.err)
				}
				var failure error
				for i := range batchSize {
					err := <-errs
					if !errors.Is(err, ErrLogFailed) {
						t.Errorf("Append error = %v, want ErrLogFailed", err)
					}
					if i == 0 {
						failure = err
					}
					// compares identity: rolling after the failure would fail too, and replace the error
					if err != failure {
						t.Errorf("Append error = %v, want the same error for the whole batch: %v", err, failure)
					}
				}

				seg.log = file
				must(t, w.Close())
				written, err := io.ReadAll(r)
				must(t, err)
				if want := tt.wantWritten * recordSize; len(written) != want {
					t.Fatalf("%d bytes were written, want %d in a single batch", len(written), want)
				}

				// none of the batch is visible, and the log stays failed
				checkAppendsRejected(t, l)
				checkLog(t, l, 0, 1)

				// a crash can leave any part of the batch on disk, here one record and half of the next.
				// recovery keeps the whole one even though its append failed: an error means that a record
				// may be lost, not that it is
				_, err = file.Write(written[:recordSize+recordSize/2])
				must(t, err)
				survivor := written[headerSize:recordSize]
				record := func(offset int) []byte {
					if offset == 1 {
						return survivor // appends race for their place in the batch, so it can be any of them
					}
					return payload(offset)
				}
				l = reopen(t, l)
				checkLogFunc(t, l, 0, 2, record)
				appendRecords(t, l, 2, 6)
				checkLogFunc(t, l, 0, 6, record)
			})
		})
	}
}

// the old segment is sealed, but the new one can't be created
func TestFailedRollNewSegment(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	n := recordsPerSegment
	appendRecords(t, l, 0, n)

	// a directory in the new segment's place
	blocker := l.segmentPath(n)
	must(t, os.Mkdir(blocker, 0755))
	if _, err := l.Append(payload(n)); !errors.Is(err, ErrLogFailed) {
		t.Errorf("Append error = %v, want errLogFailed", err)
	}
	must(t, os.Remove(blocker))

	// an empty record still fits in the old segment, so this one wouldn't try to roll again
	if _, err := l.Append(nil); !errors.Is(err, ErrLogFailed) {
		t.Errorf("Append(nil) error = %v, want errLogFailed", err)
	}
	checkAppendsRejected(t, l)
	checkReads(t, l, 0, n)

	l = reopen(t, l)
	appendRecords(t, l, n, 2*n)
	checkLog(t, l, 0, 2*n)
}

// recovery only repairs the last segment, so if the old segment's records can't be synced,
// the roll has to stop before adding a new one
func TestFailedRollLogSync(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	n := recordsPerSegment
	appendRecords(t, l, 0, n)

	// syncing a closed file fails
	must(t, l.activeSegment().log.Close())
	if _, err := l.Append(payload(n)); !errors.Is(err, ErrLogFailed) {
		t.Errorf("Append error = %v, want errLogFailed", err)
	}
	if got := fileNames(t, l.segmentDir()); len(got) != 1 {
		t.Errorf("segment files = %v, want only the old segment", got)
	}

	l.Close() // reports that the log file is already closed
	l = mustOpenConfig(t, l.dir, l.cfg)
	appendRecords(t, l, n, 2*n)
	checkLog(t, l, 0, 2*n)
}

// sealing fails after the index was unmapped. reads can't use the index anymore,
// so they have to return an error instead of panicking
func TestFailedRollSeal(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	n := recordsPerSegment
	appendRecords(t, l, 0, n)

	// truncating a read-only file fails
	seg := l.activeSegment()
	readOnly, err := os.Open(seg.index.Name())
	must(t, err)
	must(t, seg.index.Close())
	seg.index = readOnly
	if _, err := l.Append(payload(n)); !errors.Is(err, ErrLogFailed) {
		t.Errorf("Append error = %v, want errLogFailed", err)
	}

	checkAppendsRejected(t, l)
	if _, err := l.Read(0); err == nil || errors.Is(err, ErrOffsetNotFound) {
		t.Errorf("Read(0) error = %v, want an index error", err)
	}

	l = reopen(t, l)
	appendRecords(t, l, n, 2*n)
	checkLog(t, l, 0, 2*n)
}

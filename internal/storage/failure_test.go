package storage

import (
	"errors"
	"os"
	"testing"
)

// after a failed write, sync or roll, what's on disk may not match what's in memory,
// so the log has to reject appends until it's reopened

// checks that appends are rejected and leave the active segment's file alone
func checkAppendsRejected(t *testing.T, l *Log) {
	t.Helper()
	path := l.segmentPath(l.activeSegment().baseOffset)
	before := fileSize(t, path)
	for range 3 {
		if _, err := l.Append(payload(0)); !errors.Is(err, errLogFailed) {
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
	if _, err := l.Append(payload(1)); !errors.Is(err, errLogFailed) {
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

// the old segment is sealed, but the new one can't be created
func TestFailedRollNewSegment(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	n := recordsPerSegment
	appendRecords(t, l, 0, n)

	// a directory in the new segment's place
	blocker := l.segmentPath(n)
	must(t, os.Mkdir(blocker, 0755))
	if _, err := l.Append(payload(n)); !errors.Is(err, errLogFailed) {
		t.Errorf("Append error = %v, want errLogFailed", err)
	}
	must(t, os.Remove(blocker))

	// an empty record still fits in the old segment, so this one wouldn't try to roll again
	if _, err := l.Append(nil); !errors.Is(err, errLogFailed) {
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
	if _, err := l.Append(payload(n)); !errors.Is(err, errLogFailed) {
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
	if _, err := l.Append(payload(n)); !errors.Is(err, errLogFailed) {
		t.Errorf("Append error = %v, want errLogFailed", err)
	}

	checkAppendsRejected(t, l)
	if _, err := l.Read(0); err == nil || errors.Is(err, errOffsetNotFound) {
		t.Errorf("Read(0) error = %v, want an index error", err)
	}

	l = reopen(t, l)
	appendRecords(t, l, n, 2*n)
	checkLog(t, l, 0, 2*n)
}

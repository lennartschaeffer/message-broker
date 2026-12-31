package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

// every test record has a payload of exactly 5 bytes, so segment sizes are predictable
const (
	payloadSize       = 5
	recordSize        = headerSize + payloadSize
	maxSegmentSize    = 40 // not a multiple of recordSize, so full segments have a byte to spare
	recordsPerSegment = maxSegmentSize / recordSize
	segmentBytes      = recordsPerSegment * recordSize // size of a full segment
	indexInterval     = 20                             // indexes every second record, so reads have to scan from an entry

	noLimit = math.MaxInt
)

func testConfig(maxLogBytes int) Config {
	return Config{MaxPayloadBytes: payloadSize, MaxSegmentBytes: maxSegmentSize, MaxLogBytes: maxLogBytes, IndexIntervalBytes: indexInterval}
}

func payload(offset int) []byte {
	return fmt.Appendf(nil, "%05d", offset)
}

func mustOpen(t *testing.T, dir string, maxLogBytes int) *Log {
	t.Helper()
	return mustOpenConfig(t, dir, testConfig(maxLogBytes))
}

func mustOpenConfig(t *testing.T, dir string, cfg Config) *Log {
	t.Helper()
	l, err := Open(dir, cfg)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

// closes the log and opens it again, like a restart
func reopen(t *testing.T, l *Log) *Log {
	t.Helper()
	mustClose(t, l)
	return mustOpenConfig(t, l.dir, l.cfg)
}

func mustClose(t *testing.T, l *Log) {
	t.Helper()
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// appends records with offsets [from, to)
func appendRecords(t *testing.T, l *Log, from, to int) {
	t.Helper()
	appendRecordsFunc(t, l, from, to, payload)
}

// like appendRecords, but record says what to store at each offset
func appendRecordsFunc(t *testing.T, l *Log, from, to int, record func(offset int) []byte) {
	t.Helper()
	for want := from; want < to; want++ {
		got, err := l.Append(record(want))
		if err != nil {
			t.Fatalf("Append offset %d: %v", want, err)
		}
		if got != want {
			t.Fatalf("Append returned offset %d, want %d", got, want)
		}
	}
}

// checks that the log holds exactly the offsets [from, to), in memory and on disk
func checkLog(t *testing.T, l *Log, from, to int) {
	t.Helper()
	checkLogFunc(t, l, from, to, payload)
}

// like checkLog, but record says what should be stored at each offset
func checkLogFunc(t *testing.T, l *Log, from, to int, record func(offset int) []byte) {
	t.Helper()
	if got := l.nextOffset(); got != to {
		t.Errorf("nextOffset = %d, want %d", got, to)
	}
	for offset := from; offset < to; offset++ {
		got, err := l.Read(offset)
		if err != nil {
			t.Errorf("Read(%d): %v", offset, err)
		} else if want := record(offset); !bytes.Equal(got, want) {
			t.Errorf("Read(%d) = %q, want %q", offset, got, want)
		}
	}
	for _, offset := range []int{-1, from - 1, to, to + 1} {
		if _, err := l.Read(offset); !errors.Is(err, ErrOffsetNotFound) {
			t.Errorf("Read(%d) error = %v, want errOffsetNotFound", offset, err)
		}
	}

	var wantLogs, wantIndexes []string
	for _, seg := range l.segments {
		wantLogs = append(wantLogs, filepath.Base(l.segmentPath(seg.baseOffset)))
		wantIndexes = append(wantIndexes, filepath.Base(l.indexPath(seg.baseOffset)))
		if got := fileSize(t, l.segmentPath(seg.baseOffset)); got != seg.segmentLogBytes {
			t.Errorf("segment %d is %d bytes on disk, but size = %d", seg.baseOffset, got, seg.segmentLogBytes)
		}
		// the active index is preallocated, so only sealed ones have an exact size
		if got := fileSize(t, l.indexPath(seg.baseOffset)); seg != l.activeSegment() && got != indexEntrySize*seg.indexEntries {
			t.Errorf("index %d is %d bytes on disk, but indexEntries = %d", seg.baseOffset, got, seg.indexEntries)
		}
	}
	if got := fileNames(t, l.segmentDir()); !slices.Equal(got, wantLogs) {
		t.Errorf("segment files = %v, want %v", got, wantLogs)
	}
	if got := fileNames(t, l.indexDir()); !slices.Equal(got, wantIndexes) {
		t.Errorf("index files = %v, want %v", got, wantIndexes)
	}
}

func fileNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func fileSize(t *testing.T, path string) int {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return int(info.Size())
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// fails the test if a setup step like deleting a file didn't work
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// ---- config ----

func TestOpenRejectsBadConfig(t *testing.T) {
	tests := map[string]Config{
		"record can't fit in a segment": {MaxPayloadBytes: 5, MaxSegmentBytes: 12, MaxLogBytes: 100, IndexIntervalBytes: 20},
		"MaxLogBytes not set":           {MaxPayloadBytes: 5, MaxSegmentBytes: 13, IndexIntervalBytes: 20},
		"IndexIntervalBytes not set":    {MaxPayloadBytes: 5, MaxSegmentBytes: 13, MaxLogBytes: 100},
		"empty":                         {},
	}
	for name, cfg := range tests {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "log")
			if _, err := Open(dir, cfg); err == nil {
				t.Error("Open succeeded, want an error")
			}
			if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
				t.Error("Open created files despite the bad config")
			}
		})
	}
}

func TestSegmentSizes(t *testing.T) {
	// 13 fits exactly one record per segment, 26 exactly two, 1000 keeps them all in one
	for _, size := range []int{13, 14, 26, 1000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			cfg := testConfig(noLimit)
			cfg.MaxSegmentBytes = size
			l := mustOpenConfig(t, t.TempDir(), cfg)
			appendRecords(t, l, 0, 20)
			checkLog(t, l, 0, 20)
			l = reopen(t, l)
			appendRecords(t, l, 20, 30)
			checkLog(t, l, 0, 30)
			for _, seg := range l.segments {
				if seg.segmentLogBytes > size {
					t.Errorf("segment %d is %d bytes, over the limit of %d", seg.baseOffset, seg.segmentLogBytes, size)
				}
			}
		})
	}
}

// records over a lowered limit are still valid, recovery must not treat them as corrupt
func TestLoweredLimitsKeepOldRecords(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	n := 2 * recordsPerSegment
	appendRecords(t, l, 0, n)
	mustClose(t, l)

	l = mustOpenConfig(t, l.dir, Config{MaxPayloadBytes: 1, MaxSegmentBytes: 9, MaxLogBytes: noLimit, IndexIntervalBytes: indexInterval})
	checkLog(t, l, 0, n)
	if _, err := l.Append(payload(n)); err == nil {
		t.Error("Append accepted a payload over the new limit")
	}

	// seals the second segment, whose index has more entries than the new limits allow.
	// both segments are full and offsets are relative, so their indexes should be the same
	if _, err := l.Append(nil); err != nil {
		t.Fatal(err)
	}
	want, got := readFile(t, l.indexPath(0)), readFile(t, l.indexPath(recordsPerSegment))
	if !bytes.Equal(got, want) {
		t.Errorf("index sealed under the lowered limit = %v, want %v", got, want)
	}
}

// ---- append and read ----

func TestAppendAndRead(t *testing.T) {
	l := mustOpen(t, filepath.Join(t.TempDir(), "new", "dir"), noLimit)
	checkLog(t, l, 0, 0)

	n := 5 * recordsPerSegment
	appendRecords(t, l, 0, n)
	checkLog(t, l, 0, n)
	if len(l.segments) != 5 {
		t.Errorf("got %d segments, want 5", len(l.segments))
	}
}

func TestAppendEmptyPayload(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	if _, err := l.Append(nil); err != nil {
		t.Fatal(err)
	}
	got, err := l.Read(0)
	if err != nil || len(got) != 0 {
		t.Errorf("Read(0) = %q, %v, want an empty record", got, err)
	}
}

// empty payloads and an interval of one header index every record, which is the most entries
// a segment can have, and must fit in the preallocated index
func TestFullIndex(t *testing.T) {
	cfg := testConfig(noLimit)
	cfg.IndexIntervalBytes = headerSize
	cfg.MaxSegmentBytes = 10 * headerSize
	l := mustOpenConfig(t, t.TempDir(), cfg)
	for range 25 {
		if _, err := l.Append(nil); err != nil {
			t.Fatal(err)
		}
	}
	if got := l.segments[0].segmentLogEntries; got != 10 {
		t.Errorf("first segment has %d records, want 10", got)
	}
	l = reopen(t, l)
	for offset := range 25 {
		if _, err := l.Read(offset); err != nil {
			t.Errorf("Read(%d): %v", offset, err)
		}
	}
}

// a sealed index that lost all its entries gives an error, and doesn't break opening or closing
func TestEmptySealedIndex(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, l, 0, 2*recordsPerSegment)
	mustClose(t, l)
	must(t, os.Truncate(l.indexPath(0), 0))

	l = mustOpen(t, l.dir, noLimit)
	if _, err := l.Read(0); err == nil || errors.Is(err, ErrOffsetNotFound) {
		t.Errorf("Read(0) error = %v, want an invalid index error", err)
	}
	mustClose(t, l)
}

func TestAppendRejectsOversizedPayload(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	if _, err := l.Append(make([]byte, payloadSize+1)); err == nil {
		t.Error("Append accepted a payload over MaxPayloadBytes")
	}
	// the rejected record must not use up an offset
	appendRecords(t, l, 0, 2)
	checkLog(t, l, 0, 2)
}

func TestLogsAreIndependent(t *testing.T) {
	a := mustOpen(t, t.TempDir(), noLimit)
	b := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, a, 0, 5)
	appendRecords(t, b, 0, 3)
	mustClose(t, a)
	checkLog(t, b, 0, 3)
}

// run with -race. reads share file handles, so they must not share a cursor
func TestConcurrentReads(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	n := 5 * recordsPerSegment
	appendRecords(t, l, 0, n)

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for offset := range n {
				got, err := l.Read(offset)
				if err != nil || !bytes.Equal(got, payload(offset)) {
					t.Errorf("Read(%d) = %q, %v", offset, got, err)
				}
			}
		})
	}
	wg.Wait()
}

// run with -race. reads happen while the writer is appending, rolling and deleting segments
func TestConcurrentAppendsAndReads(t *testing.T) {
	limits := map[string]int{
		"no retention": noLimit,
		"retention":    2 * segmentBytes,
	}
	for name, limit := range limits {
		t.Run(name, func(t *testing.T) {
			l := mustOpen(t, t.TempDir(), limit)
			const writers = 8
			const perWriter = 5 * recordsPerSegment

			var mu sync.Mutex
			stored := map[int][]byte{} // what was appended at each offset

			var wg sync.WaitGroup
			for w := range writers {
				wg.Go(func() {
					for i := range perWriter {
						want := payload(w*perWriter + i) // different for every append
						offset, err := l.Append(want)
						if err != nil {
							t.Errorf("Append: %v", err)
							return
						}
						mu.Lock()
						if _, ok := stored[offset]; ok {
							t.Errorf("offset %d was returned twice", offset)
						}
						stored[offset] = want
						mu.Unlock()

						// a record has to be readable as soon as Append returns
						got, err := l.Read(offset)
						if limit != noLimit && errors.Is(err, ErrOffsetNotFound) {
							continue // the other writers already pushed it out
						}
						if err != nil || !bytes.Equal(got, want) {
							t.Errorf("Read(%d) = %q, %v, want %q", offset, got, err, want)
						}
					}
				})
			}
			wg.Wait()

			first := l.segments[0].baseOffset
			if deleted := first > 0; deleted != (limit != noLimit) {
				t.Errorf("first offset is %d with a limit of %d", first, limit)
			}
			record := func(offset int) []byte { return stored[offset] }
			checkLogFunc(t, l, first, writers*perWriter, record)
			l = reopen(t, l)
			checkLogFunc(t, l, first, writers*perWriter, record)
		})
	}
}

// run with -race. every append that races Close either succeeds and is still there after a restart,
// or returns ErrClosed and leaves nothing behind. a bug here can also show up as a panic
// (send on a closed channel) or a hang (an append that never gets its reply)
func TestCloseRacingAppend(t *testing.T) {
	const rounds = 20 // each round only gets one chance to hit the race
	const writers = 8

	for range rounds {
		l := mustOpen(t, t.TempDir(), noLimit)

		var mu sync.Mutex
		stored := map[int][]byte{} // what was appended at each offset

		var running, wg sync.WaitGroup
		running.Add(writers)
		for w := range writers {
			wg.Go(func() {
				for i := 0; ; i++ {
					want := payload(w*10000 + i) // different for every append
					offset, err := l.Append(want)
					if i == 0 {
						running.Done()
					}
					if err != nil {
						if !errors.Is(err, ErrClosed) {
							t.Errorf("Append error = %v, want ErrClosed", err)
						}
						return
					}
					mu.Lock()
					if _, ok := stored[offset]; ok {
						t.Errorf("offset %d was returned twice", offset)
					}
					stored[offset] = want
					mu.Unlock()
				}
			})
		}

		// the writers only stop once they see the log is closed, so Close always overlaps with appends
		running.Wait()
		if err := l.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		wg.Wait()

		// exactly the successful appends: a missing one was lost, an extra one was written despite ErrClosed
		l = mustOpenConfig(t, l.dir, l.cfg)
		checkLogFunc(t, l, 0, len(stored), func(offset int) []byte { return stored[offset] })
		mustClose(t, l)
	}
}

// ---- restart and recovery ----

func TestReopen(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	l = reopen(t, l)
	checkLog(t, l, 0, 0)

	n := 3 * recordsPerSegment
	appendRecords(t, l, 0, n)
	l = reopen(t, l)
	checkLog(t, l, 0, n)

	appendRecords(t, l, n, 2*n)
	l = reopen(t, l)
	checkLog(t, l, 0, 2*n)
}

// an invalid last record is dropped, and its offset is reused by the next append
func TestRecoverCorruptTail(t *testing.T) {
	// each gets the bytes of the last record
	tests := map[string]func(record []byte) []byte{
		"short crc":    func(r []byte) []byte { return r[:2] },
		"no length":    func(r []byte) []byte { return r[:4] },
		"short length": func(r []byte) []byte { return r[:6] },
		"no data":      func(r []byte) []byte { return r[:8] },
		"short data":   func(r []byte) []byte { return r[:10] },
		"bad length":   func(r []byte) []byte { r[4] = 0xff; return r },
		"bad crc":      func(r []byte) []byte { r[0] ^= 1; return r },
	}
	for name, corrupt := range tests {
		t.Run(name, func(t *testing.T) {
			l := mustOpen(t, t.TempDir(), noLimit)
			n := 3 * recordsPerSegment
			appendRecords(t, l, 0, n)
			path := l.segmentPath(l.activeSegment().baseOffset)
			mustClose(t, l)

			data := readFile(t, path)
			start := len(data) - recordSize
			data = append(data[:start:start], corrupt(data[start:])...)
			must(t, os.WriteFile(path, data, 0644))

			l = mustOpen(t, l.dir, noLimit)
			checkLog(t, l, 0, n-1)
			appendRecords(t, l, n-1, n+1)
			l = reopen(t, l)
			checkLog(t, l, 0, n+1)
		})
	}
}

func TestRecoverMissingIndex(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	n := 3 * recordsPerSegment
	appendRecords(t, l, 0, n)
	path := l.indexPath(0)
	want := readFile(t, path)
	mustClose(t, l)

	must(t, os.Remove(path))
	// left behind by a crash during an earlier rebuild
	must(t, os.WriteFile(path+".tmp", []byte("partial"), 0644))

	l = mustOpen(t, l.dir, noLimit)
	checkLog(t, l, 0, n)
	if got := readFile(t, path); !bytes.Equal(got, want) {
		t.Errorf("rebuilt index = %v, want %v", got, want)
	}
}

func TestRecoverMissingIndexDir(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	n := 3 * recordsPerSegment
	appendRecords(t, l, 0, n)
	mustClose(t, l)

	must(t, os.RemoveAll(l.indexDir()))
	l = mustOpen(t, l.dir, noLimit)
	checkLog(t, l, 0, n)
}

// only the last segment can have a torn write, so corruption in an older one must not be truncated away
func TestCorruptSealedSegment(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, l, 0, 3*recordsPerSegment)
	mustClose(t, l)
	must(t, os.Truncate(l.segmentPath(0), 6))

	l = mustOpen(t, l.dir, noLimit)
	if _, err := l.Read(0); !errors.Is(err, errCorrupt) {
		t.Errorf("Read(0) error = %v, want errCorrupt", err)
	}
	mustClose(t, l)

	// rebuilding its index needs the records, so now Open has to fail
	must(t, os.Remove(l.indexPath(0)))
	if _, err := Open(l.dir, testConfig(noLimit)); !errors.Is(err, errCorrupt) {
		t.Errorf("Open error = %v, want errCorrupt", err)
	}
	if got := fileSize(t, l.segmentPath(0)); got != 6 {
		t.Errorf("segment was changed to %d bytes, want 6", got)
	}
}

func TestOpenRejectsUnexpectedSegmentName(t *testing.T) {
	for _, name := range []string{"5.log", "notes.txt"} {
		l := mustOpen(t, t.TempDir(), noLimit)
		mustClose(t, l)
		must(t, os.WriteFile(filepath.Join(l.segmentDir(), name), nil, 0644))
		if _, err := Open(l.dir, testConfig(noLimit)); err == nil {
			t.Errorf("Open accepted a segment named %q", name)
		}
	}
}

// recovery truncates on errCorrupt, so a failed read must never be reported as one
func TestIOErrorIsNotCorrupt(t *testing.T) {
	// a directory can be opened and has a size, but reading it fails
	dir := t.TempDir()
	must(t, os.Mkdir(filepath.Join(dir, "x"), 0755))
	fp, err := os.Open(dir)
	must(t, err)
	defer fp.Close()

	if _, err := readSegmentRecord(0, fp); err == nil || errors.Is(err, errCorrupt) {
		t.Errorf("readSegmentRecord error = %v, want an I/O error", err)
	}
	if _, _, _, err := scanSegment(dir); err == nil || errors.Is(err, errCorrupt) {
		t.Errorf("scanSegment error = %v, want an I/O error", err)
	}
}

func TestFailedRebuildKeepsOldIndex(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, l, 0, 1)
	want := readFile(t, l.indexPath(0))

	// a non-empty directory in the temp file's place makes writing it fail
	must(t, os.MkdirAll(filepath.Join(l.indexPath(0)+".tmp", "x"), 0755))
	if _, _, err := l.rebuildIndex(0, nil); err == nil {
		t.Fatal("rebuildIndex succeeded, want an error")
	}
	if got := readFile(t, l.indexPath(0)); !bytes.Equal(got, want) {
		t.Errorf("index = %v, want it unchanged: %v", got, want)
	}
}

// ---- retention ----
//
// retention runs when the log rolls to a new segment, while that segment is still empty.
// it drops the oldest segments while the rest still add up to at least MaxLogBytes

// fills n segments, then adds one more record so the last of them is rolled. returns the next offset
func fillAndRoll(t *testing.T, l *Log, n int) int {
	t.Helper()
	next := n*recordsPerSegment + 1
	appendRecords(t, l, l.nextOffset(), next)
	return next
}

func TestRetentionBoundary(t *testing.T) {
	tests := []struct {
		name        string
		maxLogBytes int
		wantFirst   int // oldest offset left after filling 3 segments and rolling
	}{
		{"rest is over the limit", 2*segmentBytes - 1, recordsPerSegment},
		{"rest is exactly the limit", 2 * segmentBytes, recordsPerSegment},
		{"rest is one byte short", 2*segmentBytes + 1, 0},
		{"no limit", noLimit, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l := mustOpen(t, t.TempDir(), tt.maxLogBytes)
			next := fillAndRoll(t, l, 3)
			checkLog(t, l, tt.wantFirst, next)
		})
	}
}

// however much is appended, the log stays at the limit plus the active segment
func TestRetentionBoundsLogSize(t *testing.T) {
	l := mustOpen(t, t.TempDir(), 3*segmentBytes)
	next := fillAndRoll(t, l, 20)
	checkLog(t, l, 17*recordsPerSegment, next)
	if len(l.segments) != 4 {
		t.Errorf("got %d segments, want 3 full ones and the active one", len(l.segments))
	}
}

// even the smallest limit keeps the active segment and the full one before it
func TestRetentionSmallestLimit(t *testing.T) {
	l := mustOpen(t, t.TempDir(), 1)
	next := fillAndRoll(t, l, 5)
	checkLog(t, l, 4*recordsPerSegment, next)
}

func TestRetentionClosesDeletedSegment(t *testing.T) {
	l := mustOpen(t, t.TempDir(), segmentBytes)
	oldest := l.segments[0]
	fillAndRoll(t, l, 2)
	if _, err := oldest.log.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("deleted segment's log is still open: %v", err)
	}
	if _, err := oldest.index.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Errorf("deleted segment's index is still open: %v", err)
	}
}

// deleted offsets stay deleted, and new records carry on from the old offsets
func TestRetentionSurvivesReopen(t *testing.T) {
	l := mustOpen(t, t.TempDir(), 2*segmentBytes)
	next := fillAndRoll(t, l, 6)
	l = reopen(t, l)
	checkLog(t, l, 4*recordsPerSegment, next)

	next = fillAndRoll(t, l, 9)
	checkLog(t, l, 7*recordsPerSegment, next)
}

// the index is removed before the log, so a crash in between leaves a segment without an index.
// it should come back on restart, and get deleted by the next roll
func TestRetentionInterruptedDelete(t *testing.T) {
	l := mustOpen(t, t.TempDir(), 2*segmentBytes)
	next := fillAndRoll(t, l, 4)
	mustClose(t, l)
	must(t, os.Remove(l.indexPath(2*recordsPerSegment)))

	l = mustOpenConfig(t, l.dir, l.cfg)
	checkLog(t, l, 2*recordsPerSegment, next)

	next = fillAndRoll(t, l, 5)
	checkLog(t, l, 3*recordsPerSegment, next)
}

// a log far over the limit, e.g. because the limit was lowered, should shrink to it on the next roll
func TestRetentionLoweredLimit(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	fillAndRoll(t, l, 10)
	mustClose(t, l)

	l = mustOpen(t, l.dir, 2*segmentBytes)
	next := fillAndRoll(t, l, 11)
	checkLog(t, l, 9*recordsPerSegment, next)
}

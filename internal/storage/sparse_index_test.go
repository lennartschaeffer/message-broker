package storage

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"os"
	"testing"
)

// these tests use random record sizes and several index entries per segment, so most reads
// have to scan from an entry, and a wrong position can't line up with a record by accident

const maxRandomPayload = 50

func sparseConfig(maxLogBytes int) Config {
	return Config{MaxPayloadBytes: maxRandomPayload, MaxSegmentBytes: 1024, MaxLogBytes: maxLogBytes, IndexIntervalBytes: 64}
}

// a random record of 0 to maxRandomPayload bytes. seeded with the offset, so the same offset
// always gives the same record and the tests don't have to remember what they wrote
func randomRecord(offset int) []byte {
	r := rand.New(rand.NewPCG(1, uint64(offset)))
	data := make([]byte, r.IntN(maxRandomPayload+1))
	for i := range data {
		data[i] = byte(r.Uint32())
	}
	return data
}

// Append continues from these, so recovery has to restore them exactly
func checkIndexState(t *testing.T, got, want *Segment) {
	t.Helper()
	if got.indexEntries != want.indexEntries || got.lastIndexedPos != want.lastIndexedPos {
		t.Errorf("recovered indexEntries, lastIndexedPos = %d, %d, want %d, %d",
			got.indexEntries, got.lastIndexedPos, want.indexEntries, want.lastIndexedPos)
	}
}

func TestRandomRecords(t *testing.T) {
	l := mustOpenConfig(t, t.TempDir(), sparseConfig(noLimit))
	appendRecordsFunc(t, l, 0, 500, randomRecord)
	checkLogFunc(t, l, 0, 500, randomRecord)

	// make sure the test really covers a sparse index over many segments
	if len(l.segments) < 10 {
		t.Errorf("got %d segments, want at least 10", len(l.segments))
	}
	for _, seg := range l.segments[:len(l.segments)-1] {
		if seg.indexEntries < 2 || seg.indexEntries >= seg.segmentLogEntries {
			t.Errorf("segment %d has %d index entries for %d records, want a sparse index", seg.baseOffset, seg.indexEntries, seg.segmentLogEntries)
		}
	}
}

// restarts several times, so appends continue from different points within a segment
func TestRandomRecordsRestart(t *testing.T) {
	l := mustOpenConfig(t, t.TempDir(), sparseConfig(noLimit))
	next := 0
	for _, n := range []int{200, 1, 7, 50, 142} {
		appendRecordsFunc(t, l, next, next+n, randomRecord)
		next += n

		before := l.activeSegment()
		l = reopen(t, l)
		checkIndexState(t, l.activeSegment(), before)
		checkLogFunc(t, l, 0, next, randomRecord)
	}
}

// cuts the last record short at every possible byte. if it was indexed, its entry has to go too
func TestRandomRecordsTornTail(t *testing.T) {
	for name, wantIndexed := range map[string]bool{"last record indexed": true, "last record not indexed": false} {
		t.Run(name, func(t *testing.T) {
			l := mustOpenConfig(t, t.TempDir(), sparseConfig(noLimit))
			appendRecordsFunc(t, l, 0, 100, randomRecord)

			// keep appending until the last record is what this case needs
			last := l.nextOffset() - 1
			var lastSize int
			for {
				last++
				appendRecordsFunc(t, l, last, last+1, randomRecord)
				lastSize = headerSize + len(randomRecord(last))
				seg := l.activeSegment()
				indexed := seg.lastIndexedPos == seg.segmentLogBytes-lastSize
				if indexed == wantIndexed && seg.indexEntries > 1 {
					break
				}
			}
			before := l.activeSegment()
			path := l.segmentPath(before.baseOffset)
			mustClose(t, l)
			data := readFile(t, path)

			for cut := 1; cut < lastSize; cut++ {
				must(t, os.WriteFile(path, data[:len(data)-cut], 0644))
				l = mustOpenConfig(t, l.dir, l.cfg)
				checkLogFunc(t, l, 0, last, randomRecord)

				// writing the lost record again should give the exact same state as before
				appendRecordsFunc(t, l, last, last+1, randomRecord)
				checkIndexState(t, l.activeSegment(), before)
				checkLogFunc(t, l, 0, last+1, randomRecord)
				mustClose(t, l)
				if t.Failed() {
					t.Fatalf("failed with %d of %d bytes cut off", cut, lastSize)
				}
			}
		})
	}
}

func TestRandomRecordsMissingSealedIndex(t *testing.T) {
	l := mustOpenConfig(t, t.TempDir(), sparseConfig(noLimit))
	appendRecordsFunc(t, l, 0, 200, randomRecord)
	path := l.indexPath(l.segments[len(l.segments)/2].baseOffset) // a sealed one, with a base offset over 0
	mustClose(t, l)
	must(t, os.Remove(path))

	l = mustOpenConfig(t, l.dir, l.cfg)
	checkLogFunc(t, l, 0, 200, randomRecord) // also checks that the index file is back
}

func TestRebuiltIndexesAreIdentical(t *testing.T) {
	l := mustOpenConfig(t, t.TempDir(), sparseConfig(noLimit))
	appendRecordsFunc(t, l, 0, 200, randomRecord)
	mustClose(t, l)

	want := map[string][]byte{}
	for _, seg := range l.segments {
		path := l.indexPath(seg.baseOffset)
		want[path] = readFile(t, path)
	}
	must(t, os.RemoveAll(l.indexDir()))

	l = mustOpenConfig(t, l.dir, l.cfg)
	mustClose(t, l)
	for path, wantData := range want {
		if got := readFile(t, path); !bytes.Equal(got, wantData) {
			t.Errorf("rebuilt %s = %v, want %v", path, got, wantData)
		}
	}
}

func TestRandomRecordsRetention(t *testing.T) {
	l := mustOpenConfig(t, t.TempDir(), sparseConfig(4096))
	appendRecordsFunc(t, l, 0, 500, randomRecord)

	first := l.segments[0].baseOffset
	if first == 0 {
		t.Fatal("no segments were deleted")
	}
	check := func() {
		t.Helper()
		checkLogFunc(t, l, first, 500, randomRecord) // also checks that the deleted files are gone
		for offset := range first {
			if _, err := l.Read(offset); !errors.Is(err, ErrOffsetNotFound) {
				t.Errorf("Read(%d) error = %v, want errOffsetNotFound", offset, err)
			}
		}
	}
	check()
	l = reopen(t, l)
	check()
}

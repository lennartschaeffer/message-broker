package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenTwice(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, l, 0, 1)

	// looks like a torn write to recovery, which would cut it off
	must(t, l.activeSegment().write([]byte("part")))
	path := l.segmentPath(0)
	before := fileSize(t, path)

	if _, err := Open(l.dir, l.cfg); !errors.Is(err, ErrAlreadyOpen) {
		t.Fatalf("second Open: err = %v, want ErrAlreadyOpen", err)
	}
	if got := fileSize(t, path); got != before {
		t.Errorf("second Open changed the segment from %d to %d bytes", before, got)
	}

	l = reopen(t, l)
	checkLog(t, l, 0, 1)
}

func TestFailedOpenReleasesLock(t *testing.T) {
	l := mustOpen(t, t.TempDir(), noLimit)
	appendRecords(t, l, 0, 1)
	mustClose(t, l)

	badName := filepath.Join(l.segmentDir(), "bad.log")
	must(t, os.WriteFile(badName, nil, 0644))
	if _, err := Open(l.dir, l.cfg); err == nil || errors.Is(err, ErrAlreadyOpen) {
		t.Fatalf("Open with a bad segment name: err = %v, want a name error", err)
	}
	must(t, os.Remove(badName))

	l = mustOpenConfig(t, l.dir, l.cfg)
	checkLog(t, l, 0, 1)
}

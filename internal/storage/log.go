// Package storage implements a crash-safe, append-only log split into segments
package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"message-broker/internal/record"
)

type FsyncPolicy int

const (
	FsyncBatch FsyncPolicy = iota // fsync every batch before replying, default
	FsyncNone                     // leave flushing to the OS
)

type Config struct {
	MaxPayloadBytes    int
	MaxSegmentBytes    int
	MaxLogBytes        int
	IndexIntervalBytes int         // minimum distance in the log between two indexed records
	FsyncPolicy        FsyncPolicy // will add interval later if time
}

// a batch stops collecting requests once it reaches this size, so it can exceed it by at most one request
const MaxBatchBytes = 1 << 20

func (c Config) validate() error {
	if largest := headerSize + c.MaxPayloadBytes; largest > c.MaxSegmentBytes {
		return fmt.Errorf("MaxSegmentBytes (%d) is too small for the largest record (%d)", c.MaxSegmentBytes, largest)
	}
	if c.MaxLogBytes <= 0 {
		return fmt.Errorf("MaxLogBytes (%d) must be positive", c.MaxLogBytes)
	}
	if c.IndexIntervalBytes <= 0 {
		return fmt.Errorf("IndexIntervalBytes (%d) must be positive", c.IndexIntervalBytes)
	}
	switch c.FsyncPolicy {
	case FsyncBatch, FsyncNone:
	default:
		return fmt.Errorf("unknown FsyncPolicy (%d)", c.FsyncPolicy)
	}
	return nil
}

// one or more records that are written together, same segment and with consecutive offsets
type appendReq struct {
	frame       []byte // encoded records, one after the other
	recordSizes []int  // encoded size of each record in frame
	done        chan result
}

type result struct {
	offset int // offset of request's first record
	err    error
}

type Log struct {
	dir            string
	cfg            Config
	segments       []*Segment
	failure        error // set by the first failed append, after which all appends are rejected
	writerDone     chan struct{}
	appendRequests chan appendReq
	mu             sync.RWMutex
	segmentMu      sync.RWMutex
	closed         bool
	lock           *os.File // closing it releases the lock
}

var ErrAlreadyOpen = errors.New("log is already open")

var ErrOffsetNotFound = errors.New("offset not found")

// the log can't be appended to until it's reopened, which runs recovery
var ErrLogFailed = errors.New("log failed, reopen it to append again")

var ErrClosed = errors.New("log is closed")

var ErrEmptyBatch = errors.New("batch has no records")

var ErrBatchTooLarge = errors.New("batch doesn't fit in a segment")

var ErrPayloadTooLarge = errors.New("data exceeds maximum byte size")

func (l *Log) MaxPayloadBytes() int { return l.cfg.MaxPayloadBytes }

// closes every segment's files and releases the lock
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.appendRequests)
	l.mu.Unlock()
	<-l.writerDone

	var syncErr error
	if l.failure == nil { //fsync on close
		if err := l.activeSegment().sync(); err != nil {
			syncErr = err
		}
	}

	l.segmentMu.Lock()
	res := l.closeSegments()
	l.segmentMu.Unlock()

	lockErr := l.lock.Close() // last, another broker can open the log after this
	return errors.Join(syncErr, res, lockErr)
}

func (l *Log) closeSegments() error {
	var errs []error
	for _, seg := range l.segments {
		errs = append(errs, seg.Close())
	}
	return errors.Join(errs...)
}

func (l *Log) segmentDir() string { return filepath.Join(l.dir, "segments") }
func (l *Log) indexDir() string   { return filepath.Join(l.dir, "indexes") }

// a segment and its index always share the same base name, derived from the base offset
func (l *Log) segmentPath(baseOffset int) string {
	return filepath.Join(l.segmentDir(), fmt.Sprintf("%020d.log", baseOffset))
}

func (l *Log) indexPath(baseOffset int) string {
	return filepath.Join(l.indexDir(), fmt.Sprintf("%020d.index", baseOffset))
}

func (l *Log) activeSegment() *Segment {
	return l.segments[len(l.segments)-1]
}

// the offset the next appended record will get
func (l *Log) nextOffset() int {
	active := l.activeSegment()
	return active.baseOffset + active.segmentLogEntries
}

// opens the log stored in dir, creating it if it doesn't exist, and recovers from any earlier crash
func Open(dir string, cfg Config) (*Log, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	l := &Log{
		dir:            dir,
		cfg:            cfg,
		writerDone:     make(chan struct{}),
		appendRequests: make(chan appendReq),
	}

	if err := os.MkdirAll(l.segmentDir(), 0755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(l.indexDir(), 0755); err != nil {
		return nil, err
	}

	// recovery would truncate records that another broker is still writing
	lock, err := lockFile(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, err
	}
	l.lock = lock

	if err := l.loadSegments(); err != nil {
		l.lock.Close()
		return nil, err
	}

	go l.writeLoop()

	return l, nil
}

// repairs and opens the segments on disk, or creates the first one. the directory has to be locked
func (l *Log) loadSegments() error {
	baseOffsets, err := l.listBaseOffsets()
	if err != nil {
		return err
	}

	if len(baseOffsets) == 0 {
		return l.addSegment(0)
	}

	last := len(baseOffsets) - 1
	for _, baseOffset := range baseOffsets[:last] {
		if err := l.repairSealedSegment(baseOffset); err != nil {
			return err
		}
	}
	logEntries, indexEntries, lastIndexedPos, err := l.repairLastSegment(baseOffsets[last])
	if err != nil {
		return err
	}

	// all indexes are in place now, so the files can be opened
	if err := l.openSegments(baseOffsets, logEntries, indexEntries, lastIndexedPos); err != nil {
		l.closeSegments()
		return err
	}
	return nil
}

// returns the base offset of every segment on disk, in ascending order
func (l *Log) listBaseOffsets() ([]int, error) {
	// ReadDir sorts by name, which is also sorted by offset since the names are zero padded
	segmentEntries, err := os.ReadDir(l.segmentDir())
	if err != nil {
		return nil, err
	}

	var baseOffsets []int
	for _, entry := range segmentEntries {
		baseOffset, err := strconv.Atoi(strings.TrimSuffix(entry.Name(), ".log"))
		if err != nil {
			return nil, fmt.Errorf("couldnt convert segment name %q to int", entry.Name())
		}
		// paths are derived from the base offset, so the name has to be exactly what we'd generate
		if entry.Name() != filepath.Base(l.segmentPath(baseOffset)) {
			return nil, fmt.Errorf("unexpected segment name %q", entry.Name())
		}
		baseOffsets = append(baseOffsets, baseOffset)
	}

	return baseOffsets, nil
}

func (l *Log) writeLoop() {
	defer close(l.writerDone) // tells Close we're finished

	for req := range l.appendRequests {
		var group []appendReq
		groupBytes := 0
		for _, br := range l.batch(req) {
			newSegmentLogSize := l.activeSegment().segmentLogBytes + groupBytes + len(br.frame)
			// the segment can't fit this request on top of the group, so finish the segment and start a new one
			if l.failure == nil && newSegmentLogSize > l.cfg.MaxSegmentBytes {
				l.flushBatch(group)
				group, groupBytes = nil, 0

				// rolling syncs the segment again, which must not happen after a failed flush
				if l.failure == nil {
					if err := l.rollAndRetain(); err != nil {
						l.failure = fmt.Errorf("%w: %w", ErrLogFailed, err)
					}
				}
			}

			if l.failure != nil {
				br.done <- result{err: l.failure}
				continue
			}

			group = append(group, br)
			groupBytes += len(br.frame)
		}
		l.flushBatch(group)
	}
}

// writes the group to the active segment with a single fsync, then replies to every caller in it.
// if the write fails, nothing is committed and the log is marked as failed
func (l *Log) flushBatch(group []appendReq) {
	if len(group) == 0 {
		return
	}

	var groupBytes []byte
	for _, req := range group {
		groupBytes = append(groupBytes, req.frame...)
	}

	seg := l.activeSegment()
	if err := seg.write(groupBytes); err != nil {
		l.failure = fmt.Errorf("%w: %w", ErrLogFailed, err)
		for _, req := range group {
			req.done <- result{err: l.failure}
		}
		return
	}

	if l.cfg.FsyncPolicy == FsyncBatch {
		if err := seg.sync(); err != nil { // only fsync on batch
			l.failure = fmt.Errorf("%w: %w", ErrLogFailed, err)
			for _, req := range group {
				req.done <- result{err: l.failure}
			}
			return
		}
	}

	// commit each record on its own since this is all in-memory work
	offset := l.nextOffset()
	l.segmentMu.Lock()
	for _, req := range group {
		for _, size := range req.recordSizes {
			seg.commit(size, l.cfg.IndexIntervalBytes)
		}
	}
	l.segmentMu.Unlock()

	for _, req := range group {
		req.done <- result{offset: offset}
		offset += len(req.recordSizes)
	}
}

// drains the appendRequests channel while we can fit more messages in our batch
func (l *Log) batch(rq appendReq) []appendReq {
	totalBytes := len(rq.frame)
	var requests []appendReq
	requests = append(requests, rq)

	for totalBytes < MaxBatchBytes {
		select {
		case newReq, ok := <-l.appendRequests:
			{
				if !ok {
					return requests
				}
				requests = append(requests, newReq)
				totalBytes += len(newReq.frame)
			}
		default:
			{
				return requests
			}
		}
	}

	return requests
}

// adds a record to the end of the log and returns its offset
func (l *Log) Append(b []byte) (int, error) {
	return l.AppendBatch([][]byte{b})
}

// adds records to the end of the log with consecutive offsets, and returns the offset of the first one.
// readers see either all of them or none, but a crash partway through can keep only the first few.
func (l *Log) AppendBatch(payloads [][]byte) (int, error) {
	if len(payloads) == 0 {
		return 0, ErrEmptyBatch
	}
	recordSizes := make([]int, len(payloads))
	totalBytes := 0
	for i, payload := range payloads {
		if len(payload) > l.cfg.MaxPayloadBytes {
			return 0, ErrPayloadTooLarge
		}
		recordSizes[i] = headerSize + len(payload)
		totalBytes += recordSizes[i]
	}
	if totalBytes > l.cfg.MaxSegmentBytes {
		return 0, fmt.Errorf("%w: %d bytes, must be at most %d", ErrBatchTooLarge, totalBytes, l.cfg.MaxSegmentBytes)
	}

	frame := make([]byte, 0, totalBytes)
	for _, payload := range payloads {
		frame = record.Append(frame, payload)
	}

	l.mu.RLock()
	if l.closed {
		l.mu.RUnlock()
		return 0, ErrClosed
	}
	doneCh := make(chan result, 1)
	req := appendReq{frame: frame, recordSizes: recordSizes, done: doneCh}
	l.appendRequests <- req
	l.mu.RUnlock()
	res := <-req.done

	return res.offset, res.err
}

func (l *Log) rollAndRetain() error {
	l.segmentMu.Lock()
	defer l.segmentMu.Unlock()
	if err := l.roll(); err != nil {
		return err
	}
	return l.enforceRetention()
}

// delete oldest segments as long as the rest still puts us above / on the size limit
func (l *Log) enforceRetention() error {
	totalSize := 0
	for _, seg := range l.segments {
		totalSize += seg.segmentLogBytes
	}
	for len(l.segments) > 1 && totalSize-l.segments[0].segmentLogBytes >= l.cfg.MaxLogBytes {
		firstLog := l.segments[0]
		totalSize -= firstLog.segmentLogBytes
		l.segments = slices.Delete(l.segments, 0, 1)
		firstLog.Close()
		// remove index then log, since we can always rebuild the index
		if err := os.Remove(firstLog.index.Name()); err != nil {
			return err
		}
		if err := os.Remove(firstLog.log.Name()); err != nil {
			return err
		}
		// fsync directories
		if err := syncPath(l.indexDir()); err != nil {
			return err
		}
		if err := syncPath(l.segmentDir()); err != nil {
			return err
		}
	}
	return nil
}

func (l *Log) roll() error {
	offset := l.nextOffset()
	seg := l.activeSegment()
	// seal before adding the new segment: after a crash in between, this is still the last segment,
	// so its index gets rebuilt. the other way round it could keep its preallocated zeros
	if err := seg.seal(); err != nil {
		return err
	}
	if err := l.addSegment(offset); err != nil {
		return err
	}
	return nil
}

func (l *Log) findSegment(offset int) (*Segment, error) {
	// the target segment will be the last segment where the base offset is <= offset
	var targetSegment *Segment
	for _, seg := range l.segments {
		if seg.baseOffset <= offset {
			targetSegment = seg
		}
	}
	if targetSegment == nil {
		return nil, ErrOffsetNotFound
	}
	return targetSegment, nil
}

// returns the record at offset, or errOffsetNotFound if there is none.
// any other error means the record should exist but couldn't be read
func (l *Log) Read(offset int) ([]byte, error) {
	l.segmentMu.RLock()
	defer l.segmentMu.RUnlock()

	if offset < 0 || offset >= l.nextOffset() {
		return nil, ErrOffsetNotFound
	}

	seg, err := l.findSegment(offset)
	if err != nil {
		return nil, err
	}

	relativeOffset := offset - seg.baseOffset

	return seg.read(relativeOffset)
}

// returns encoded records starting at offset, up to the end of its segment. the last one may be cut short.
// the first record is always whole, even if it's larger than maxBytes
func (l *Log) ReadBatch(offset, maxBytes int) (records []byte, highWatermark int, err error) {
	l.segmentMu.RLock()
	defer l.segmentMu.RUnlock()

	highWatermark = l.nextOffset()
	if offset == highWatermark {
		return nil, highWatermark, nil // caught up
	}
	if offset < 0 || offset > highWatermark {
		return nil, 0, ErrOffsetNotFound
	}

	seg, err := l.findSegment(offset)
	if err != nil {
		return nil, 0, err
	}

	relativeOffset := offset - seg.baseOffset
	pos, size, err := seg.findBatch(relativeOffset, maxBytes)
	if err != nil {
		return nil, 0, err
	}

	records = make([]byte, size)
	if err := readFullAt(seg.log, records, pos); err != nil {
		return nil, 0, err
	}
	return records, highWatermark, nil
}

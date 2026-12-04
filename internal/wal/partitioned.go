package wal

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/fnv"
	"path/filepath"
	"sort"
	"sync"

	messageLog "mq/internal/log"
)

const (
	partitionedMetaSuffix = "-meta.log"
	partitionedFmt        = "wal-%d.log"
)

type PartitionedWAL struct {
	dir            string
	partitionCount int
	segmentBytes   int64
	wals           []*WAL
	metaWAL        *WAL
	mu             sync.Mutex
	closed         bool
	closeErr       error
}

type recordEntry struct {
	offset uint64
	record messageLog.Record
	topic  string
	entry  Entry
}

func OpenPartitioned(dir string, partitionCount int, segmentBytes int64, apply func(Entry) error) (*PartitionedWAL, error) {
	if partitionCount < 1 {
		return nil, errors.New("partition count must be positive")
	}
	if apply == nil {
		return nil, errors.New("replay apply callback is required")
	}
	if segmentBytes == 0 {
		segmentBytes = DefaultSegmentBytes
	}
	if segmentBytes < MinSegmentBytes {
		return nil, fmt.Errorf("segment size must be at least %d bytes", MinSegmentBytes)
	}

	pw := &PartitionedWAL{
		dir:            dir,
		partitionCount: partitionCount,
		segmentBytes:   segmentBytes,
		wals:           make([]*WAL, partitionCount),
	}

	var allRecords []recordEntry

	for p := 0; p < partitionCount; p++ {
		path := filepath.Join(dir, partitionPath(p))
		w, entries, err := Open(path)
		if err != nil {
			pw.closeAll()
			return nil, err
		}
		pw.wals[p] = w
		for _, entry := range entries {
			switch entry.Kind {
			case PublishEntry:
				allRecords = append(allRecords, recordEntry{
					offset: entry.Record.Offset,
					record: entry.Record,
					topic:  entry.Topic,
					entry:  entry,
				})
			case BatchEntry, IdempotentBatchEntry:
				for _, record := range entry.Records {
					allRecords = append(allRecords, recordEntry{
						offset: record.Offset,
						record: record,
						topic:  entry.Topic,
						entry:  entry,
					})
				}
			}
		}
	}

	sort.Slice(allRecords, func(i, j int) bool {
		return allRecords[i].offset < allRecords[j].offset
	})

	for _, re := range allRecords {
		singleEntry := Entry{Kind: PublishEntry, Topic: re.topic, Record: re.record}
		if err := apply(singleEntry); err != nil {
			pw.closeAll()
			return nil, err
		}
	}

	metaPath := filepath.Join(dir, metaPath())
	mw, metaEntries, err := Open(metaPath)
	if err != nil {
		pw.closeAll()
		return nil, err
	}
	pw.metaWAL = mw
	for _, entry := range metaEntries {
		if err := apply(entry); err != nil {
			pw.closeAll()
			return nil, err
		}
	}

	return pw, nil
}

func partitionPath(partition int) string {
	return fmt.Sprintf(partitionedFmt, partition)
}

func metaPath() string {
	return "wal-meta" + partitionedMetaSuffix
}

func partitionForKey(key []byte, partitionCount int) int {
	if partitionCount == 1 || len(key) == 0 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write(key)
	return int(h.Sum64() % uint64(partitionCount))
}

func (w *PartitionedWAL) partitionForEntry(entry Entry) int {
	switch entry.Kind {
	case PublishEntry:
		return partitionForKey(entry.Record.Key, w.partitionCount)
	case BatchEntry, IdempotentBatchEntry:
		if len(entry.Records) > 0 {
			return partitionForKey(entry.Records[0].Key, w.partitionCount)
		}
		return 0
	default:
		return -1
	}
}

func (w *PartitionedWAL) AppendPublish(partition int, topic string, record messageLog.Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if partition < 0 || partition >= w.partitionCount {
		return fmt.Errorf("partition %d out of range", partition)
	}
	return w.wals[partition].AppendPublish(topic, record)
}

func (w *PartitionedWAL) AppendBatch(partition int, topic string, records []messageLog.Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if partition < 0 || partition >= w.partitionCount {
		return fmt.Errorf("partition %d out of range", partition)
	}
	return w.wals[partition].AppendBatch(topic, records)
}

func (w *PartitionedWAL) AppendIdempotentBatch(partition int, requestID, topic, producerID string, sequence uint64, records []messageLog.Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if partition < 0 || partition >= w.partitionCount {
		return fmt.Errorf("partition %d out of range", partition)
	}
	return w.wals[partition].AppendIdempotentBatch(requestID, topic, producerID, sequence, records)
}

func (w *PartitionedWAL) AppendCommit(group, topic string, nextOffset uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.metaWAL.AppendCommit(group, topic, nextOffset)
}

func (w *PartitionedWAL) AppendRetention(topic string, startOffset uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.metaWAL.AppendRetention(topic, startOffset)
}

func (w *PartitionedWAL) AppendGroupMember(group, topic, memberID string, action uint8, partitions uint8) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.metaWAL.AppendGroupMember(group, topic, memberID, action, partitions)
}

func (w *PartitionedWAL) AppendMetaEntry(entry Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.metaWAL.AppendEntry(entry)
}

func (w *PartitionedWAL) AppendGroup(entries []Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	for _, entry := range entries {
		partition := w.partitionForEntry(entry)
		if partition >= 0 {
			if err := w.wals[partition].AppendEntry(entry); err != nil {
				return err
			}
		} else {
			if err := w.metaWAL.AppendEntry(entry); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *PartitionedWAL) AppendFramesChecked(offset int64, data []byte, validate func([]Entry) error) ([]Entry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, ErrClosed
	}
	if len(data) == 0 {
		return nil, errors.New("replication frame body must not be empty")
	}

	entries, _, err := decodeFrames(data)
	if err != nil {
		return nil, fmt.Errorf("decode replicated WAL frames: %w", err)
	}

	if validate != nil {
		if err := validate(entries); err != nil {
			return nil, fmt.Errorf("replicated entries are invalid: %w", err)
		}
	}

	for _, entry := range entries {
		partition := w.partitionForEntry(entry)
		if partition >= 0 {
			if err := w.wals[partition].AppendEntry(entry); err != nil {
				return nil, err
			}
		} else {
			if err := w.metaWAL.AppendEntry(entry); err != nil {
				return nil, err
			}
		}
	}
	return entries, nil
}

func (w *PartitionedWAL) Size() (int64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, ErrClosed
	}
	var total int64
	for _, wal := range w.wals {
		size, err := wal.Size()
		if err != nil {
			return 0, err
		}
		total += size
	}
	if w.metaWAL != nil {
		size, err := w.metaWAL.Size()
		if err != nil {
			return 0, err
		}
		total += size
	}
	return total, nil
}

func (w *PartitionedWAL) HashPrefix(offset int64) ([sha256.Size]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return [sha256.Size]byte{}, ErrClosed
	}
	hasher := sha256.New()
	for _, wal := range w.wals {
		wal.mu.Lock()
		position := wal.base
		for position < wal.totalSize {
			frame, _, err := wal.readFrameAtLocked(position)
			if err != nil {
				wal.mu.Unlock()
				return [sha256.Size]byte{}, err
			}
			hasher.Write(frame)
			position += int64(len(frame))
		}
		wal.mu.Unlock()
	}
	if w.metaWAL != nil {
		w.metaWAL.mu.Lock()
		position := w.metaWAL.base
		for position < w.metaWAL.totalSize {
			frame, _, err := w.metaWAL.readFrameAtLocked(position)
			if err != nil {
				w.metaWAL.mu.Unlock()
				return [sha256.Size]byte{}, err
			}
			hasher.Write(frame)
			position += int64(len(frame))
		}
		w.metaWAL.mu.Unlock()
	}
	var digest [sha256.Size]byte
	copy(digest[:], hasher.Sum(nil))
	return digest, nil
}

func (w *PartitionedWAL) TrimPrefixTo(offset int64) error {
	return nil
}

func (w *PartitionedWAL) ReadFramesUntil(offset, end int64, maxBytes int) ([]byte, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, ErrClosed
	}
	if end < 0 {
		end = w.totalSize()
	}
	if offset < 0 || offset > end || end > w.totalSize() {
		return nil, fmt.Errorf("WAL read range %d..%d is outside WAL size %d", offset, end, w.totalSize())
	}
	if offset == end || maxBytes <= 0 {
		return []byte{}, nil
	}

	var allFrames []byte
	for _, wal := range w.wals {
		wal.mu.Lock()
		position := wal.base
		for position < wal.totalSize {
			frame, _, err := wal.readFrameAtLocked(position)
			if err != nil {
				wal.mu.Unlock()
				return nil, err
			}
			allFrames = append(allFrames, frame...)
			position += int64(len(frame))
		}
		wal.mu.Unlock()
	}
	if w.metaWAL != nil {
		w.metaWAL.mu.Lock()
		position := w.metaWAL.base
		for position < w.metaWAL.totalSize {
			frame, _, err := w.metaWAL.readFrameAtLocked(position)
			if err != nil {
				w.metaWAL.mu.Unlock()
				return nil, err
			}
			allFrames = append(allFrames, frame...)
			position += int64(len(frame))
		}
		w.metaWAL.mu.Unlock()
	}

	if int64(len(allFrames)) < end {
		return nil, fmt.Errorf("WAL read end %d exceeds available frames %d", end, len(allFrames))
	}
	result := allFrames[offset:end]
	if int64(len(result)) > int64(maxBytes) {
		result = result[:maxBytes]
	}
	return result, nil
}

func (w *PartitionedWAL) totalSize() int64 {
	var total int64
	for _, wal := range w.wals {
		size, _ := wal.Size()
		total += size
	}
	if w.metaWAL != nil {
		size, _ := w.metaWAL.Size()
		total += size
	}
	return total
}

func (w *PartitionedWAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return w.closeErr
	}
	w.closed = true
	var errs []error
	for _, wal := range w.wals {
		if err := wal.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if w.metaWAL != nil {
		if err := w.metaWAL.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		w.closeErr = errors.Join(errs...)
		return w.closeErr
	}
	return nil
}

func (w *PartitionedWAL) closeAll() {
	for _, wal := range w.wals {
		if wal != nil {
			_ = wal.Close()
		}
	}
	if w.metaWAL != nil {
		_ = w.metaWAL.Close()
	}
}

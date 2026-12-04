package broker

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

var (
	ErrStaleSnapshot    = errors.New("snapshot generation predates the installed snapshot")
	ErrSnapshotRejected = errors.New("replicated snapshot was rejected")
)

type SnapshotFileMeta struct {
	Generation uint64
	WALOffset  int64
	Digest     [sha256.Size]byte
	Size       int64
}

func (b *Broker) SnapshotIdentity() (SnapshotFileMeta, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.snapshotGeneration == 0 || b.snapshotSize == 0 {
		return SnapshotFileMeta{}, false
	}
	return SnapshotFileMeta{
		Generation: b.snapshotGeneration,
		WALOffset:  b.snapshotCheckpoint,
		Digest:     b.snapshotDigest,
		Size:       b.snapshotSize,
	}, true
}

func (b *Broker) ExportSnapshot() (*os.File, SnapshotFileMeta, error) {
	meta, ok := b.SnapshotIdentity()
	if !ok {
		return nil, SnapshotFileMeta{}, errors.New("no broker snapshot exists")
	}
	file, err := os.Open(filepath.Join(b.dataDir, snapshotFileName))
	if err != nil {
		return nil, SnapshotFileMeta{}, fmt.Errorf("%w: open snapshot file: %v", ErrSnapshotRejected, err)
	}
	info, err := file.Stat()
	if err != nil {
		closeErr := file.Close()
		return nil, SnapshotFileMeta{}, errors.Join(fmt.Errorf("%w: stat snapshot file: %v", ErrSnapshotRejected, err), closeErr)
	}
	if info.Size() != meta.Size {
		closeErr := file.Close()
		return nil, SnapshotFileMeta{}, errors.Join(fmt.Errorf("%w: snapshot file on disk reported %d bytes, recorded %d bytes", ErrSnapshotRejected, info.Size(), meta.Size), closeErr)
	}
	return file, meta, nil
}

func (b *Broker) TrimWALPrefix(offset int64) error {
	b.writeMu.Lock()
	defer b.writeMu.Unlock()

	if b.closing || b.closed {
		return ErrBrokerClosed
	}
	if b.unavailable != nil {
		return fmt.Errorf("%w: %v", ErrBrokerUnavailable, b.unavailable)
	}
	if b.partitionedWal == nil {
		return errors.New("WAL replication requires a persistent broker")
	}
	if err := b.partitionedWal.TrimPrefixTo(offset); err != nil {
		b.setUnavailableLocked(err)
		return fmt.Errorf("%w: trim WAL prefix: %v", ErrBrokerUnavailable, err)
	}
	return nil
}

func (b *Broker) InstallReplicaSnapshot(stream io.Reader, generation uint64, digest [sha256.Size]byte, epoch uint64) error {
	b.writeMu.Lock()
	defer b.writeMu.Unlock()

	if b.closing || b.closed {
		return ErrBrokerClosed
	}
	if !b.readOnly {
		return ErrNotFollower
	}
	if err := b.captureLeaderEpoch(epoch); err != nil {
		return err
	}
	if b.unavailable != nil {
		return fmt.Errorf("%w: %v", ErrBrokerUnavailable, b.unavailable)
	}
	if b.partitionedWal == nil || b.dataDir == "" {
		return errors.New("snapshot install requires a persistent broker")
	}
	return fmt.Errorf("%w: snapshot install not supported with partitioned WAL", ErrSnapshotRejected)
}

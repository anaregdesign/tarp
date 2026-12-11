package tarp

import (
	"context"

	"github.com/anaregdesign/tarp/internal/engine"
)

// PreparedBackup owns one point-in-time native backup cut. It allows one copy
// attempt and must be closed if not consumed. Its zero value is closed.
type PreparedBackup struct {
	prepared *engine.PreparedBackup
}

// PrepareBackup captures the committed DATA and read view under the same writer
// gate, then sizes the portable image without reading DATA or touching a
// destination. Later writes and compaction do not change the cut. This call
// shares one slot per DB with [DB.Backup] and [DB.BackupWithSnapshot]; a
// competing call returns [ErrBusy]. ctx controls preparation, not the handle.
func (db *DB) PrepareBackup(ctx context.Context) (*PreparedBackup, error) {
	prepared, err := (*engine.DB)(db).PrepareBackup(ctx)
	if err != nil {
		return nil, err
	}
	return &PreparedBackup{prepared: prepared}, nil
}

// EncodedBytes returns the exact sum of file lengths in the completed image:
// CURRENT, MANIFEST, all copied DATA (including headers), and BACKUP. It does
// not include filesystem allocation overhead or source repair and validation
// scratch. The size does not change, even after CopyTo or Close.
func (b *PreparedBackup) EncodedBytes() uint64 {
	if b == nil || b.prepared == nil {
		return 0
	}
	return b.prepared.EncodedBytes()
}

// CopyTo consumes the prepared cut, even on failure. As in [DB.Backup], the
// destination must not exist and its parent must be caller-controlled. If
// inspect is non-nil, it borrows a snapshot of the cut after the staged copy
// passes validation and before publication, as in [DB.BackupWithSnapshot].
// Cancellation observed before publication leaves the destination unselected.
// An uncertain destination must be inspected before retrying with a new capture.
func (b *PreparedBackup) CopyTo(ctx context.Context, destination string, inspect func(*Snapshot) error) error {
	if b == nil || b.prepared == nil {
		return ErrClosed
	}
	var callback func(*engine.Snapshot) error
	if inspect != nil {
		callback = func(s *engine.Snapshot) error { return inspect((*Snapshot)(s)) }
	}
	return b.prepared.CopyTo(ctx, destination, callback)
}

// Close releases an unused cut. It is idempotent and does not interrupt a
// copy already in flight; that call releases its pins before returning.
// Closing the DB also releases an unused cut and waits for an in-flight copy.
func (b *PreparedBackup) Close() error {
	if b == nil || b.prepared == nil {
		return nil
	}
	return b.prepared.Close()
}

// BackupWithSnapshot publishes a backup as in [DB.Backup] and invokes inspect
// with a read view of the exact committed state in the image. After validating
// the staged copy, it calls inspect once before publishing the destination.
// A callback error cancels publication and is returned to the caller.
//
// Writes can proceed during the copy and callback. The snapshot is borrowed
// for the duration of inspect and is closed when the operation returns.
// Supply a non-nil callback and keep the source DB open until it returns. Use ctx for
// reads and scans in inspect when they should honor cancellation.
func (db *DB) BackupWithSnapshot(ctx context.Context, destination string, inspect func(*Snapshot) error) error {
	if inspect == nil {
		return (*engine.DB)(db).BackupWithSnapshot(ctx, destination, nil)
	}
	return (*engine.DB)(db).BackupWithSnapshot(ctx, destination, func(snapshot *engine.Snapshot) error {
		return inspect((*Snapshot)(snapshot))
	})
}

// BackupWithSnapshot publishes a backup and supplies a typed read view of
// the exact cut. See [DB.BackupWithSnapshot] for callback and lifetime rules.
func (db *TypedDB[K, V]) BackupWithSnapshot(ctx context.Context, destination string, inspect func(*TypedSnapshot[K, V]) error) error {
	if inspect == nil {
		return db.core.BackupWithSnapshot(ctx, destination, nil)
	}
	return db.core.BackupWithSnapshot(ctx, destination, func(snapshot *Snapshot) error {
		return inspect(&TypedSnapshot[K, V]{snap: snapshot, codecs: db.View()})
	})
}

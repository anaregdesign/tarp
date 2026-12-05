package tarp

import (
	"context"
	"syscall"

	"github.com/anaregdesign/tarp/internal/engine"
)

// BackupWithDestinationLease acquires space for the exact encoded destination
// image of a single committed cut before copying any image file. Use acquire's
// borrowed directory connection to identify the destination filesystem during
// the callback. A successful acquire must return a nonnil release. Tarp calls
// any returned release after publication or attempted cleanup, including on
// refusal. A nonnil inspect observes the same cut as [DB.BackupWithSnapshot].
//
// The encoded byte total covers the destination image files. Directory and
// filesystem overhead, verification workspace, and later image retention have
// their own lifetimes. Callbacks must return promptly and must not wait for the
// source DB to close. Acquire and inspect should honor ctx cancellation.
func (db *DB) BackupWithDestinationLease(
	ctx context.Context, destination string, inspect func(*Snapshot) error,
	acquire func(context.Context, syscall.RawConn, uint64) (func(), error),
) error {
	var view func(*engine.Snapshot) error
	if inspect != nil {
		view = func(snapshot *engine.Snapshot) error { return inspect((*Snapshot)(snapshot)) }
	}
	return (*engine.DB)(db).BackupWithDestinationLease(ctx, destination, view, acquire)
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

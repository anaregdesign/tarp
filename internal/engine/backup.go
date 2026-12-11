package engine

import (
	"context"
	"errors"
	"time"

	"github.com/anaregdesign/tarp/internal/storage"
)

// Backup durably publishes a consistent point-in-time directory while writes
// continue. Destination must not exist, and its parent must be caller-controlled.
func (db *DB) Backup(ctx context.Context, destination string) error {
	return db.backupImage(ctx, destination, nil)
}

// BackupWithSnapshot gives the caller a borrowed view of the frozen backup cut
// while its validated copy is still private.
func (db *DB) BackupWithSnapshot(ctx context.Context, destination string, inspect func(*Snapshot) error) error {
	if inspect == nil {
		return operationError("backup", "snapshot", errors.New("tarp: nil snapshot callback"))
	}
	return db.backupImage(ctx, destination, inspect)
}

func (db *DB) backupImage(ctx context.Context, destination string, inspect func(*Snapshot) error) error {
	if err := db.admit(); err != nil {
		return err
	}
	defer db.done()
	b, err := db.prepareBackup(ctx, inspect != nil)
	if err != nil {
		return err
	}
	defer b.release()
	return b.copyTo(ctx, destination, inspect)
}

// PreparedBackup owns one frozen native backup cut.
type PreparedBackup struct {
	db           *DB
	capture      *storage.Capture
	image        *storage.BackupImage
	snapshot     *Snapshot
	encodedBytes uint64
	copying      bool // guarded by db.life
}

func (db *DB) PrepareBackup(ctx context.Context) (*PreparedBackup, error) {
	if err := db.admit(); err != nil {
		return nil, err
	}
	defer db.done()
	return db.prepareBackup(ctx, true)
}

// The caller remains admitted until preparation is finished, even if Close
// starts while the writer gate or image metadata is being captured.
func (db *DB) prepareBackup(ctx context.Context, withSnapshot bool) (*PreparedBackup, error) {
	if ctx == nil {
		return nil, validContextError("backup")
	}
	if err := ctx.Err(); err != nil {
		return nil, operationError("backup", "context", err)
	}
	b := &PreparedBackup{db: db}
	if !db.backup.CompareAndSwap(nil, b) {
		return nil, ErrBusy
	}
	defer func() {
		if b.image == nil {
			b.release()
		}
	}()
	db.cancelAutoRecovery()
	if err := b.captureCut(ctx, withSnapshot); err != nil {
		return nil, err
	}
	image, err := storage.NewBackupImage(ctx, b.capture, db.store.Config)
	if err != nil {
		return nil, operationError("backup", "image size", err)
	}
	b.image, b.encodedBytes = image, image.EncodedBytes()
	return b, nil
}

func (b *PreparedBackup) captureCut(ctx context.Context, withSnapshot bool) error {
	db := b.db
	db.writer.Lock()
	defer db.writer.Unlock()
	if err := ctx.Err(); err != nil {
		return operationError("backup", "wait", err)
	}
	if err := db.health(); err != nil {
		return err
	}
	capture, err := db.store.Capture()
	if err != nil {
		db.poison(err)
		return operationError("backup", "capture", err)
	}
	b.capture = capture
	if withSnapshot {
		b.snapshot, err = db.captureSnapshot()
	}
	return err
}

func (b *PreparedBackup) EncodedBytes() uint64 { return b.encodedBytes }

func (b *PreparedBackup) CopyTo(ctx context.Context, destination string, inspect func(*Snapshot) error) error {
	db := b.db
	db.life.Lock()
	if db.closing || db.backup.Load() != b {
		db.life.Unlock()
		return operationError("backup", "admission", ErrClosed)
	}
	if b.copying {
		db.life.Unlock()
		return operationError("backup", "admission", ErrBusy)
	}
	b.copying = true
	db.active++
	db.life.Unlock()
	defer db.done()
	defer b.release()
	return b.copyTo(ctx, destination, inspect)
}

func (b *PreparedBackup) Close() error {
	db := b.db
	db.life.Lock()
	defer db.life.Unlock()
	if db.backup.Load() == b && !b.copying {
		b.release()
	}
	return nil
}

// Only the admitted copier or the idle capture's closer releases its pins.
// The backup slot becomes available after all resources have been released.
func (b *PreparedBackup) release() {
	if b.snapshot != nil {
		b.snapshot.Close()
		b.snapshot = nil
	}
	if b.capture != nil {
		b.capture.Release()
		b.capture, b.image = nil, nil
	}
	b.db.backup.Store(nil)
	b.db.resumeCleaner()
	b.db.cleanerPinsReleased()
}

func (b *PreparedBackup) copyTo(ctx context.Context, destination string, inspect func(*Snapshot) error) error {
	db := b.db
	if ctx == nil {
		return validContextError("backup")
	}
	if err := errors.Join(ctx.Err(), db.health()); err != nil {
		return operationError("backup", "admission", err)
	}
	yield := func() error {
		return db.yieldToWriter(ctx, "backup.paced:after")
	}
	var beforePublish func() error
	if inspect != nil {
		beforePublish = func() error { return inspect(b.snapshot) }
	}
	err := db.store.RetryMaintenance(ctx, b.capture.Segments, func() error {
		return b.image.CopyTo(ctx, db.store.IO, destination, yield, db.newIndex, beforePublish)
	}, nil)
	if err != nil {
		var inspection *storage.BackupInspectionError
		if errors.As(err, &inspection) {
			return &OpError{Operation: "backup", Phase: "snapshot", Outcome: NotApplied, Err: err}
		}
		var source *storage.SourceError
		if errors.As(err, &source) {
			db.readFailure(err)
		}
		return operationError("backup", "copy", err)
	}
	return nil
}

// Briefly give queued or committing mutations time to use the disk and writer
// gate. Maintenance advances one batch per pause even under continuous writes.
func (db *DB) yieldToWriter(ctx context.Context, after string) error {
	if db.cleaner.writers.Load() == 0 {
		return nil
	}
	timer := time.NewTimer(2 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
		return db.store.IO.Check(after)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RestoreRequest describes the backup to verify and the new database to publish.
type RestoreRequest struct {
	Source      string
	Destination string
	Limits      RestoreLimits
}

// Restore verifies a completed backup and publishes a new, closed database.
// It never overwrites an existing destination. Source backups must be immutable.
func Restore(ctx context.Context, req RestoreRequest) error {
	return restoreWithIO(ctx, req, nil)
}

// VerifyBackup checks the complete immutable source without writing files.
func VerifyBackup(ctx context.Context, source string) (storage.BackupInfo, error) {
	if ctx == nil {
		return storage.BackupInfo{}, validContextError("verify-backup")
	}
	info, err := storage.VerifyBackup(ctx, source)
	if err != nil {
		return storage.BackupInfo{}, operationError("verify-backup", "validation", err)
	}
	return info, nil
}

// VerifyBackupWithScratch sorts the key history using scratch outside the backup
// to avoid repeated DATA passes on high-cardinality images.
func VerifyBackupWithScratch(ctx context.Context, source, scratch string) (storage.BackupInfo, error) {
	if ctx == nil {
		return storage.BackupInfo{}, validContextError("verify-backup")
	}
	info, err := storage.VerifyBackupWithScratch(ctx, source, scratch)
	if err != nil {
		return storage.BackupInfo{}, operationError("verify-backup", "validation", err)
	}
	return info, nil
}

func (l RestoreLimits) backupConfig() (storage.Config, error) {
	limits, err := l.normalized()
	return storage.Config{MaxRecordBytes: limits.MaxRecordBytes}, err
}

// Check reports whether these destination limits can hold the measured live records.
func (l RestoreLimits) Check(sizes storage.LiveRecordSizes) error {
	cfg, err := l.backupConfig()
	if err != nil {
		return err
	}
	return publicCause(cfg.CheckLimits(sizes))
}

func restoreWithIO(ctx context.Context, req RestoreRequest, fs *storage.IO) error {
	if ctx == nil {
		return validContextError("restore")
	}
	cfg, err := req.Limits.backupConfig()
	if err != nil {
		return err
	}
	if err := storage.Restore(ctx, req.Source, req.Destination, cfg, fs); err != nil {
		return operationError("restore", "validation/copy", err)
	}
	return nil
}

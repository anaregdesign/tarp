package engine

import (
	"context"
	"errors"
	"time"
)

// Scrub never rotates DATA or reads a cache. Holding the cut pins source
// files, but does not prevent writes, rotation or checkpoint publication.
func (db *DB) Scrub(ctx context.Context) error { return db.scrub(ctx, nil) }

func (db *DB) scrub(ctx context.Context, yield func() error) error {
	const op = "scrub"
	if ctx == nil {
		return validContextError(op)
	}
	if err := db.admit(); err != nil {
		return err
	}
	defer db.done()
	if !db.scrubbing.CompareAndSwap(false, true) {
		return ErrBusy
	}
	defer db.scrubbing.Store(false)

	db.writer.Lock()
	if err := errors.Join(ctx.Err(), db.health()); err != nil {
		db.writer.Unlock()
		return operationError(op, "capture", err)
	}
	cut, err := db.store.Capture()
	db.writer.Unlock()
	if err != nil {
		db.poison(err)
		return operationError(op, "capture", err)
	}
	defer func() { cut.Release(); db.cleanerPinsReleased() }()
	if err := db.store.Scrub(ctx, cut, yield); err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			db.readFailure(err)
		}
		return operationError(op, "selected DATA", err)
	}
	return db.health()
}

// Periodic maintenance has no effect on the durability of foreground calls.
// A missed refresh can cost a full replay. Recheck after failure or contention.
func (db *DB) runInspection(ctx context.Context) {
	check := time.NewTicker(time.Minute)
	defer check.Stop()
	scrub := time.NewTicker(24 * time.Hour)
	defer scrub.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-check.C:
			if db.opts.IndexMode == IndexBTree && db.opts.OpenValidation == Indexed && db.backup.Load() == nil {
				_ = db.refreshIfNeeded(ctx)
			}
		case <-scrub.C:
			_ = db.scrub(ctx, func() error {
				if db.cleaner.writers.Load() == 0 && db.backup.Load() == nil {
					return ctx.Err()
				}
				timer := time.NewTimer(time.Millisecond)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-timer.C:
					return nil
				}
			})
		}
		if db.health() != nil {
			return
		}
	}
}

const indexRefreshThreshold = 1 << 30 // leave headroom below the 4 GiB replay budget

func (db *DB) refreshIfNeeded(ctx context.Context) error {
	if db.Stats().SelectedDataBytes < indexRefreshThreshold {
		return nil
	}
	status, err := db.IndexCheckpointStatus(ctx)
	if err != nil {
		return err
	}
	if status.ChangedDataBytesExact && status.ChangedDataBytes < indexRefreshThreshold {
		return nil
	}
	return db.RefreshIndex(ctx)
}

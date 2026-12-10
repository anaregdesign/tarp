package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/anaregdesign/tarp/internal/entrysize"
	"github.com/anaregdesign/tarp/internal/storage"
)

const applyReservedOp = "apply reserved"

func ProvisionPublicationReserve(ctx context.Context, dir string, opts Options, reserve storage.PublicationReserve) error {
	const op = "provision publication reserve"
	if ctx == nil {
		return validContextError(op)
	}
	if err := ctx.Err(); err != nil {
		return operationError(op, "context", err)
	}
	opts, err := opts.normalized()
	if err != nil {
		return err
	}
	if !opts.RecoveryCapacity.Enabled() {
		return operationError(op, "options", fmt.Errorf("%w: requires Full enrollment", ErrPublicationReserve))
	}
	s, keys, err := openStore(ctx, dir, opts, true, nil, true)
	if err != nil {
		return operationError(op, "recovery", err)
	}
	err = s.ProvisionPublicationReserve(ctx, reserve)
	closeErr := errors.Join(keys.Close(), s.Close())
	if err != nil {
		return operationError(op, "provision", errors.Join(err, closeErr))
	}
	if closeErr != nil {
		return &OpError{Operation: op, Phase: "close", Outcome: Committed, Err: publicCause(closeErr)}
	}
	return nil
}

func (db *DB) ReservedBatchesRemaining() (uint32, error) {
	if err := db.admit(); err != nil {
		return 0, err
	}
	defer db.done()
	db.writer.Lock()
	defer db.writer.Unlock()
	if err := db.health(); err != nil {
		return 0, err
	}
	if !db.store.ReservedPublicationEnabled() {
		return 0, operationError("reserved batches remaining", "admission", ErrPublicationReserve)
	}
	return db.store.Current.Reserve.Remaining, nil
}

func (b PreparedMixedBatch) checkReserved() error {
	db := b.db
	if !db.store.ReservedPublicationEnabled() || db.reserveMutated {
		return operationError(applyReservedOp, "admission", fmt.Errorf("%w: requires a fresh enrolled Open", ErrPublicationReserve))
	}
	var size int64
	for _, item := range b.records {
		if db.mixedReserveLimit != 0 && len(item.key) > db.opts.RecoveryCapacity.MaxKeyBytes {
			return operationError(applyReservedOp, "admission", fmt.Errorf("%w: encoded key uses %d bytes, limit %d",
				ErrRecoveryCapacity, len(item.key), db.opts.RecoveryCapacity.MaxKeyBytes))
		}
		n := entrysize.RecordBytes(uint64(len(item.record.Key)), uint64(len(item.record.Value)))
		if n > uint64(db.opts.TargetSegmentBytes-size) {
			return operationError(applyReservedOp, "admission", ErrPublicationReserve)
		}
		size += int64(n)
	}
	if err := db.store.CheckReservedBatch(len(b.records), size); err != nil {
		return operationError(applyReservedOp, "admission", err)
	}
	if db.mixedReserveLimit != 0 {
		return nil
	}
	for _, item := range b.records {
		_, present, err := db.keys.Lookup(item.key)
		if err != nil {
			db.readFailure(err)
			return operationError(applyReservedOp, "index", err)
		}
		if !present {
			return operationError(applyReservedOp, "overwrite", fmt.Errorf("%w: reserved batch requires existing keys", ErrPublicationReserve))
		}
	}
	return nil
}

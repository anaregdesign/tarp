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
		if errors.Is(err, storage.ErrRecoveryEnrollmentRequired) {
			err = fmt.Errorf("%w: %w", ErrPublicationReserve, err)
		}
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

// MixedReserveShape bounds every requested batch. Inputs counts raw operations,
// including duplicates. EncodedBytes includes each DATA record header and the
// encoded key and value, after folding duplicates but before eliding absent
// Deletes. Charging all raw operations' bytes instead is conservative.
type MixedReserveShape struct {
	Inputs               uint32
	EncodedBytes         uint64
	MaxKeyBytes          uint64 // Longest encoded key among all inputs.
	MaxEntryPayloadBytes uint64 // Largest encoded key+value sum among all inputs, excluding the header.
}

// MixedReserveFit describes the selected allowance, independent of whether the
// requested shape fits.
type MixedReserveFit struct {
	Sequence         uint64 // Last user sequence; layout-only publication does not change it.
	RemainingBatches uint32
	BatchBytes       uint32 // Zero when unenrolled.
	BatchRecords     uint32 // Zero when unenrolled or overwrite-only.
	EligibleOnHandle bool   // A mixed slot remains and this handle has not ended its reserved prefix.
}

func (db *DB) CheckMixedReserve(batches uint32, shape MixedReserveShape) (MixedReserveFit, error) {
	const op = "check mixed reserve"
	if err := db.admit(); err != nil {
		return MixedReserveFit{}, reserveReadError(err)
	}
	defer db.done()
	db.writer.Lock()
	defer db.writer.Unlock()
	if err := db.health(); err != nil {
		return MixedReserveFit{}, reserveReadError(err)
	}
	f := db.store.Current
	r := f.Reserve
	fit := MixedReserveFit{
		Sequence:         f.LastUserSequence,
		RemainingBatches: r.Remaining,
		BatchBytes:       r.BatchBytes,
		BatchRecords:     r.BatchRecords,
		EligibleOnHandle: r.BatchRecords != 0 && r.Remaining != 0 && !db.reserveMutated,
	}
	switch {
	case !r.Enabled():
		return fit, operationError(op, "enrollment", fmt.Errorf("%w: database is not enrolled", ErrPublicationReserve))
	case r.BatchRecords == 0:
		return fit, operationError(op, "enrollment", fmt.Errorf("%w: database is enrolled for existing-key replacements only", ErrPublicationReserve))
	case batches == 0 || shape.Inputs == 0 || shape.EncodedBytes <= entrysize.RecordHeaderBytes ||
		shape.MaxKeyBytes == 0 || shape.MaxEntryPayloadBytes < shape.MaxKeyBytes:
		return fit, operationError(op, "shape", fmt.Errorf("%w: invalid batch count or mixed shape bounds", ErrInvalidOptions))
	case batches > r.Remaining:
		return fit, operationError(op, "allowance", fmt.Errorf("%w: need %d batches, have %d", ErrPublicationReserve, batches, r.Remaining))
	case shape.Inputs > r.BatchRecords:
		return fit, operationError(op, "shape", fmt.Errorf("%w: %d inputs per batch, limit %d", ErrPublicationReserve, shape.Inputs, r.BatchRecords))
	case shape.EncodedBytes > uint64(r.BatchBytes):
		return fit, operationError(op, "shape", fmt.Errorf("%w: %d encoded DATA bytes per batch, limit %d", ErrPublicationReserve, shape.EncodedBytes, r.BatchBytes))
	case shape.MaxKeyBytes > f.Recovery.MaxKeyBytes:
		return fit, operationError(op, "shape", fmt.Errorf("%w: encoded key uses %d bytes, limit %d",
			ErrRecoveryCapacity, shape.MaxKeyBytes, f.Recovery.MaxKeyBytes))
	}
	// Both entry costs depend on the sum, even when the largest key and
	// largest payload come from different inputs.
	if size := db.opts.checkEntryLimits(shape.MaxKeyBytes, shape.MaxEntryPayloadBytes-shape.MaxKeyBytes); size != nil {
		return fit, operationError(op, "shape", fmt.Errorf("entry payload bound: %w", size))
	}
	// Open verified the separate workspace for at least this many slots;
	// publication only reduces that count. Check the selected DATA and counters
	// without using the runtime pager or the in-progress compaction remap.
	if err := db.store.CheckReservedHeadroom(); err != nil {
		return fit, operationError(op, "allowance", err)
	}
	return fit, nil
}

func reserveReadError(err error) error {
	// Preserve an uncertain fencing cause without assigning a publication
	// outcome to this read.
	if fault := operationFault(err); fault != nil && fault.Outcome == Unknown {
		return errors.Join(err, ErrCommitUncertain)
	}
	return err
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

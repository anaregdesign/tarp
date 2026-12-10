package tarp

import (
	"context"

	"github.com/anaregdesign/tarp/internal/engine"
	"github.com/anaregdesign/tarp/internal/storage"
)

// PublicationReserve sizes a finite allowance in one active DATA segment.
// Each batch reserves BatchBytes of encoded DATA and one publication generation.
// BatchRecords=0 reserves two user sequences and permits only existing-key
// replacements. A positive BatchRecords reserves that many user sequences
// per batch and opts into mixed Put/Delete publication. ForegroundBytes is
// additional ordinary append space in the initial active segment only.
type PublicationReserve = storage.PublicationReserve

// ProvisionPublicationReserve enrolls a closed, initialized database already
// enrolled in RecoveryCapacity. It needs ordinary free space and exclusive
// directory ownership on supported Linux ext4. It does not advance user sequence.
func ProvisionPublicationReserve(ctx context.Context, dir string, opts Options, reserve PublicationReserve) error {
	return engine.ProvisionPublicationReserve(ctx, dir, engine.Options(opts), reserve)
}

// ApplyReserved atomically publishes a batch from the durable reserve on a
// fresh Open, before ordinary mutation attempts. Overwrite-only enrollment
// permits one admitted attempt with one or two existing-key Put inputs.
//
// Mixed enrollment permits consecutive calls. BatchRecords limits inputs;
// BatchBytes counts encoded records after duplicate keys are folded but before
// absent Deletes are elided. A nonempty selection consumes one batch; an
// all-absent Delete batch consumes none. An error after index work starts
// requires a fresh Full Open before further reserved work.
func (db *DB) ApplyReserved(batch *WriteBatch) error {
	return (*engine.DB)(db).ApplyReservedMixed(batch.Len(), batch.mixedOp)
}

// ReservedBatchesRemaining reports the selected allowance, including zero
// after exhaustion. It fails on unenrolled or unhealthy handles.
func (db *DB) ReservedBatchesRemaining() (uint32, error) {
	return (*engine.DB)(db).ReservedBatchesRemaining()
}

// MixedReserveShape bounds each otherwise valid mixed batch. Count all raw
// inputs, including duplicates. EncodedBytes includes each DATA record header
// and payload after folding duplicates but before eliding absent Deletes;
// charging all inputs instead is conservative. MaxKeyBytes and
// MaxEntryPayloadBytes cover all raw inputs. The payload is the encoded key
// plus value (only the key for a Delete), excluding the record header.
// All bounds must be positive, and the payload bound must cover the key bound.
type MixedReserveShape = engine.MixedReserveShape

// MixedReserveFit describes the selected reserve at one user sequence, even
// when the requested shape does not fit. BatchBytes is zero when unenrolled;
// a nonzero BatchBytes and zero BatchRecords identify overwrite-only mode.
// EligibleOnHandle means a mixed slot remains and the handle has not ended its
// reserved prefix, regardless of the requested shape.
type MixedReserveFit = engine.MixedReserveFit

// CheckMixedReserve checks whether batches of the given maximum shape fit the
// selected allowance on a fresh Full Open with the same effective options. It
// also reports whether this handle can still use that mixed reserve. Neither
// checking nor refusing a shape spends a batch or ends the protected prefix.
//
// A fit applies to the reported user sequence, not to a later logical cut.
// Compare Sequence with [Snapshot.Sequence] when sizing from a snapshot, and
// serialize the check and the dependent decision with other logical writes on
// the same store. Layout-only publication preserves the allowance but can end
// this handle's eligibility; [DB.ApplyReserved] checks again at publication.
// This is not a lease, a DATA validation pass, or a test of ordinary free space.
//
// [ErrPublicationReserve] covers missing, overwrite-only and insufficient
// allowances; the reported limits distinguish them. [ErrRecoveryCapacity]
// reports an oversized encoded key, and [SizeError] reports a per-entry limit.
// The batch count must be positive. [ErrClosed] and [ErrUnhealthy] return no
// cut. [ErrCommitUncertain] also matches if an uncertain publication fenced
// the handle.
func (db *DB) CheckMixedReserve(batches uint32, shape MixedReserveShape) (MixedReserveFit, error) {
	return (*engine.DB)(db).CheckMixedReserve(batches, shape)
}

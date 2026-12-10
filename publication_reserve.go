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

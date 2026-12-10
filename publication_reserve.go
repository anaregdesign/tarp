package tarp

import (
	"context"

	"github.com/anaregdesign/tarp/internal/engine"
	"github.com/anaregdesign/tarp/internal/storage"
)

// PublicationReserve sizes a finite allowance in one active DATA segment.
// Each batch reserves BatchBytes of encoded DATA, two user sequences, and
// one publication generation. ForegroundBytes requests additional ordinary
// append space in the initial active segment only. See the durability contract
// for sizing and limitations.
type PublicationReserve = storage.PublicationReserve

// ProvisionPublicationReserve enrolls a closed, initialized database already
// enrolled in RecoveryCapacity. It needs ordinary free space and exclusive
// directory ownership on supported Linux ext4. It does not advance user sequence.
func ProvisionPublicationReserve(ctx context.Context, dir string, opts Options, reserve PublicationReserve) error {
	return engine.ProvisionPublicationReserve(ctx, dir, engine.Options(opts), reserve)
}

// ApplyReserved atomically replaces one or two existing encoded keys, using
// one batch from the durable reserve. The input must contain only Put
// operations. Use a fresh Open before ordinary mutation attempts. Neither
// inserts, Deletes, nor work exceeding the provision can use this path.
func (db *DB) ApplyReserved(batch *WriteBatch) error {
	return (*engine.DB)(db).ApplyReservedMixed(batch.Len(), batch.mixedOp)
}

// ReservedBatchesRemaining reports the selected allowance, including zero
// after exhaustion. It fails on unenrolled or unhealthy handles.
func (db *DB) ReservedBatchesRemaining() (uint32, error) {
	return (*engine.DB)(db).ReservedBatchesRemaining()
}

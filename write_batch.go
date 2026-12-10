package tarp

import (
	"slices"

	"github.com/anaregdesign/tarp/internal/engine"
)

type writeBatchOp struct {
	keyStart   int
	valueStart int
	end        int
	isDelete   bool
}

// WriteBatch queues Put and idempotent Delete operations for atomic publication
// via [DB.Apply] or, for reserved replacements, [DB.ApplyReserved]. Its zero
// value is ready to use. WriteBatch is not safe for concurrent mutation without
// external synchronization. Pass the batch by pointer after first use. Keep
// the batch unchanged during either call.
type WriteBatch struct {
	ops   []writeBatchOp
	arena []byte
}

// WriteBatchSizer plans a [WriteBatch] from encoded key and value lengths
// before copying inputs. It uses constant space.
// Initialize it with [DB.WriteBatchSizer]. Copy it before calling
// [WriteBatchSizer.Add] to try a proposed append or reserve capacity for
// trailing records. When sharing a sizer across goroutines, synchronize calls
// to Add and copies of the sizer.
//
// A plan that fits satisfies the configured size and count limits for the
// described inputs. Every encoded record counts, including duplicates and
// Deletes of absent keys. [DB.Apply] determines the actual space required at
// commit time and checks database health.
type WriteBatchSizer engine.WriteBatchSizer

// WriteBatchSizer returns an empty plan with this DB's effective limits.
func (db *DB) WriteBatchSizer() WriteBatchSizer {
	return WriteBatchSizer((*engine.DB)(db).WriteBatchSizer())
}

// Add charges one proposed operation at its encoded key and value lengths.
// For a Delete, pass zero value bytes. On error, the plan is unchanged.
// An aggregate [BatchRecordBytesLimit] error leaves exact admission to
// [DB.Apply], which folds duplicate keys and elides absent Deletes.
func (s *WriteBatchSizer) Add(keyBytes, valueBytes uint64) error {
	return (*engine.WriteBatchSizer)(s).Add(keyBytes, valueBytes)
}

// Put queues an upsert of key and value. Both slices are copied into internal
// contiguous storage immediately, so callers can reuse scratch buffers across calls.
func (b *WriteBatch) Put(key, value []byte) {
	b.appendOp(key, value, false)
}

// Delete queues an idempotent removal of key. Key is copied into internal
// storage immediately. Unlike [DB.Delete] and [DB.BatchDelete], deleting an
// absent key inside a WriteBatch succeeds as a no-op at commit time.
func (b *WriteBatch) Delete(key []byte) {
	b.appendOp(key, nil, true)
}

func (b *WriteBatch) appendOp(key, value []byte, isDelete bool) {
	keyStart := len(b.arena)
	b.arena = slices.Grow(b.arena, len(key)+len(value))
	b.arena = append(b.arena, key...)
	valueStart := len(b.arena)
	b.arena = append(b.arena, value...)
	b.ops = append(b.ops, writeBatchOp{
		keyStart:   keyStart,
		valueStart: valueStart,
		end:        len(b.arena),
		isDelete:   isDelete,
	})
}

// Len returns the number of queued operations before intra-batch coalescing.
func (b *WriteBatch) Len() int {
	if b == nil {
		return 0
	}
	return len(b.ops)
}

// Reset clears all queued operations while retaining backing slice capacity for reuse.
func (b *WriteBatch) Reset() {
	if b == nil {
		return
	}
	b.ops = b.ops[:0]
	b.arena = b.arena[:0]
}

// Apply durably commits all operations in batch at one atomic commit frontier.
// Use it for transitions that must publish a new key and remove an old key
// together, or for deletes that should succeed when a key is already absent.
// [MaxWriteBatchEntries] limits the total number of queued operations.
// Duplicate keys within the batch are folded in input order so the last
// operation per distinct key wins. Deleting a key that is absent at commit time
// is a no-op and consumes no segment space. The remaining records must fit
// in one DATA segment after its header. If no records remain, Apply checks
// database health and succeeds without writing, as it does for a nil batch.
func (db *DB) Apply(batch *WriteBatch) error {
	return (*engine.DB)(db).ApplyMixed(batch.Len(), batch.mixedOp)
}

func (b *WriteBatch) mixedOp(i int) engine.MixedOp {
	op := b.ops[i]
	return engine.MixedOp{
		Key:    b.arena[op.keyStart:op.valueStart],
		Value:  b.arena[op.valueStart:op.end],
		Delete: op.isDelete,
	}
}

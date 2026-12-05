package tarp

import (
	"context"
	"iter"

	"github.com/anaregdesign/tarp/internal/engine"
)

// Snapshot is an immutable point-in-time read view of a [DB].
//
// All point reads, batch reads, key scans, and value scans on a Snapshot
// observe the database state at [Snapshot.Sequence]. Foreground writes and
// compaction can proceed while the Snapshot pins its DATA segments.
//
// Share the returned *Snapshot across goroutines. Copying the Snapshot value
// duplicates its resource bookkeeping. Call Close when finished to release the
// retained index and segment resources. Closing the owning DB also ends read
// access through the Snapshot. The caller can still call [Snapshot.Close].
type Snapshot engine.Snapshot

// Snapshot captures one committed state across multiple calls, such as a key
// scan followed by point lookups while writers continue. Close the returned
// [Snapshot] after the last read. For one known set of keys, [DB.BatchGet]
// reads them together and releases the read resources before returning.
func (db *DB) Snapshot() (*Snapshot, error) {
	snap, err := (*engine.DB)(db).Snapshot()
	return (*Snapshot)(snap), err
}

// Sequence returns the last committed user sequence at capture, or zero before the first write.
func (s *Snapshot) Sequence() uint64 {
	return (*engine.Snapshot)(s).Sequence()
}

// Get returns an independently owned copy of key's value in this snapshot, or [ErrNotFound].
func (s *Snapshot) Get(key []byte) ([]byte, error) {
	return (*engine.Snapshot)(s).Get(key)
}

// GetContext reads an independently owned value from the captured sequence.
// It observes cancellation like [DB.GetContext]. Use it for point reads
// alongside a cancellable scan of the same snapshot.
func (s *Snapshot) GetContext(ctx context.Context, key []byte) ([]byte, error) {
	return (*engine.Snapshot)(s).GetContext(ctx, key)
}

// GetAppendContext appends key's value at the captured sequence to dst, leaving
// its existing prefix intact and reusing its backing array if capacity permits.
// The result is caller-owned and never shares storage with Tarp. Pass dst[:0]
// to reuse a buffer for successive values, and do not use overlapping buffers
// for concurrent calls. The append can overwrite key if it aliases dst's spare
// capacity.
//
// An empty value returns dst unchanged with a nil error, even if dst is nil.
// On error, including [ErrNotFound], it returns nil and leaves dst unchanged.
// Cancellation and DATA verification behave as in [Snapshot.GetContext].
func (s *Snapshot) GetAppendContext(ctx context.Context, dst, key []byte) ([]byte, error) {
	return (*engine.Snapshot)(s).GetAppendContext(ctx, dst, key)
}

// GetContextWithAdmission reads an independently owned value. After finding
// key in the snapshot, it calls admit with the exact encoded value byte count
// before reading the DATA record or copying a cached value. An empty value
// calls admit with zero bytes. A missing key never calls admit. A refusal is
// returned unchanged without materializing the value.
//
// The callback runs synchronously without DB locks. The caller owns its
// reservation, including release if the read fails after admission. Key lookup,
// DATA verification and repair use their usual Tarp workspaces. Admitted reads
// may reuse existing cache entries but do not fill the cache on misses.
func (s *Snapshot) GetContextWithAdmission(ctx context.Context, key []byte, admit func(valueBytes int64) error) ([]byte, error) {
	return (*engine.Snapshot)(s).GetContextWithAdmission(ctx, key, admit)
}

// GetDataWithAdmission follows [Snapshot.GetContextWithAdmission]'s admission
// and ownership contract and always verifies the captured DATA record. It
// neither looks up nor fills the Value cache. Use it to validate stored bytes
// even when the current revision has a cached value.
func (s *Snapshot) GetDataWithAdmission(ctx context.Context, key []byte, admit func(valueBytes int64) error) ([]byte, error) {
	return (*engine.Snapshot)(s).GetDataWithAdmission(ctx, key, admit)
}

// BatchGet reads keys from this snapshot in input order. It enforces
// [MaxBatchGetEntries] and Options.MaxBatchGetValueBytes identically to [DB.BatchGet].
func (s *Snapshot) BatchGet(keys [][]byte) ([]BatchResult, error) {
	return (*engine.Snapshot)(s).BatchGet(keys)
}

// Scan yields all entries in this snapshot in unspecified order.
func (s *Snapshot) Scan(ctx context.Context) iter.Seq2[Entry, error] {
	return (*engine.Snapshot)(s).Scan(ctx)
}

// ScanPrefix yields entries in this snapshot whose encoded key starts with prefix.
func (s *Snapshot) ScanPrefix(ctx context.Context, prefix []byte) iter.Seq2[Entry, error] {
	return (*engine.Snapshot)(s).ScanPrefix(ctx, prefix)
}

// ScanRange yields entries in this snapshot with encoded keys in [lower, upper)
// in strictly ascending bytewise lexicographic order, or strictly descending
// order when [WithReverse] is passed.
func (s *Snapshot) ScanRange(ctx context.Context, lower, upper []byte, opts ...ScanOption) iter.Seq2[Entry, error] {
	return (*engine.Snapshot)(s).ScanRange(ctx, lower, upper, isReverseScan(opts))
}

// Keys yields all live keys in this snapshot without reading DATA segments.
func (s *Snapshot) Keys(ctx context.Context) iter.Seq2[[]byte, error] {
	return (*engine.Snapshot)(s).Keys(ctx)
}

// KeysPrefix yields live keys in this snapshot matching prefix without reading DATA segments.
func (s *Snapshot) KeysPrefix(ctx context.Context, prefix []byte) iter.Seq2[[]byte, error] {
	return (*engine.Snapshot)(s).KeysPrefix(ctx, prefix)
}

// KeysRange yields live keys in this snapshot in [lower, upper) in strictly
// ascending bytewise lexicographic order, or strictly descending order when
// [WithReverse] is passed, without reading DATA segments.
func (s *Snapshot) KeysRange(ctx context.Context, lower, upper []byte, opts ...ScanOption) iter.Seq2[[]byte, error] {
	return (*engine.Snapshot)(s).KeysRange(ctx, lower, upper, isReverseScan(opts))
}

// KeysRangeWithAdmission visits owned keys in the same order and bounds
// as [Snapshot.KeysRange]. Before reconstructing an ordered key or copying
// it into the result, it calls admit with its exact byte width. Returning
// an error stops the scan and yields that error unchanged.
//
// Both callbacks run without storage locks or a B+tree read permit. The
// caller owns the reservation through its last use of the yielded key,
// including release if the scan stops after admission and before yield.
// Key discovery and validation may read index pages before admission.
func (s *Snapshot) KeysRangeWithAdmission(ctx context.Context, lower, upper []byte, admit func(keyBytes int) error, opts ...ScanOption) iter.Seq2[[]byte, error] {
	return (*engine.Snapshot)(s).KeysRangeWithAdmission(ctx, lower, upper, isReverseScan(opts), admit)
}

// Close rejects subsequent reads and scans with [ErrClosed]. It releases the
// index view and DATA segment pins once the last in-flight operation or iterator
// has returned. Calling Close more than once returns nil.
func (s *Snapshot) Close() error {
	return (*engine.Snapshot)(s).Close()
}

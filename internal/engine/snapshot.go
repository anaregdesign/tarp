package engine

import (
	"bytes"
	"context"
	"fmt"
	"iter"
	"sync"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/index"
	"github.com/anaregdesign/tarp/internal/storage"
)

// Snapshot provides an immutable, multi-operation point-in-time read view of a DB.
// Safe for concurrent read and scan calls across goroutines until Close.
type Snapshot struct {
	db                *DB
	mu                sync.Mutex
	refs              int  // 1 while open + 1 per in-flight operation/iterator
	closing           bool // true once Close has been called
	view              index.View
	segments          *scanSegmentSet
	seq               uint64
	revision          uint64
	maxSeenValueBytes int64
}

// Snapshot captures the current index and pins its referenced DATA segments.
// Writers and compaction can continue while the returned view is open.
func (db *DB) Snapshot() (*Snapshot, error) {
	if err := db.admit(); err != nil {
		return nil, err
	}
	defer db.done()
	return db.captureSnapshot()
}

// captureSnapshot requires an admitted operation.
func (db *DB) captureSnapshot() (*Snapshot, error) {
	db.indexGate.RLock()
	db.state.Lock()
	if err := db.health(); err != nil {
		db.state.Unlock()
		db.indexGate.RUnlock()
		return nil, err
	}
	view := db.keys.View()
	snap := &Snapshot{
		db:                db,
		refs:              1,
		view:              view,
		segments:          db.pinScanSegments(),
		seq:               db.publishedSeq,
		revision:          db.revision,
		maxSeenValueBytes: db.maxSeenValueBytes,
	}
	db.state.Unlock()
	db.indexGate.RUnlock()
	return snap, nil
}

// Sequence returns the last user sequence captured by the snapshot.
func (s *Snapshot) Sequence() uint64 {
	return s.seq
}

func (s *Snapshot) acquire() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return ErrClosed
	}
	s.refs++
	s.mu.Unlock()
	return nil
}

func (s *Snapshot) release() {
	s.mu.Lock()
	s.refs--
	last := s.refs == 0
	view := s.view
	segments := s.segments
	if last {
		s.view = nil
		s.segments = nil
	}
	s.mu.Unlock()
	if last {
		s.freeResources(view, segments)
	}
}

func (s *Snapshot) isClosing() bool {
	s.mu.Lock()
	c := s.closing
	s.mu.Unlock()
	return c
}

func (s *Snapshot) freeResources(view index.View, segments *scanSegmentSet) {
	if view != nil {
		view.Close()
	}
	s.db.unpinScanSegments(segments)
}

// Close rejects new snapshot reads. The last active operation releases the
// index view and segment pins if an operation is still using them.
func (s *Snapshot) Close() error {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return nil
	}
	s.closing = true
	s.mu.Unlock()
	s.release()
	return nil
}

// Get returns an independently owned value at s.Sequence(), or ErrNotFound.
func (s *Snapshot) Get(key []byte) ([]byte, error) {
	return s.GetContext(context.Background(), key)
}

// GetContext allows ctx to cancel a wait for DATA repair of a captured value.
func (s *Snapshot) GetContext(ctx context.Context, key []byte) ([]byte, error) {
	return s.getContext(ctx, key, nil, nil, true)
}

// GetAppendContext appends the captured value to caller-owned dst.
func (s *Snapshot) GetAppendContext(ctx context.Context, dst, key []byte) ([]byte, error) {
	return s.getContext(ctx, key, &dst, nil, true)
}

// GetContextWithAdmission gates an owned value on its pinned index width.
func (s *Snapshot) GetContextWithAdmission(ctx context.Context, key []byte, admit func(int64) error) ([]byte, error) {
	return s.getAdmittedContext(ctx, key, admit, true)
}

// GetDataWithAdmission bypasses the Value cache and checks the captured DATA.
func (s *Snapshot) GetDataWithAdmission(ctx context.Context, key []byte, admit func(int64) error) ([]byte, error) {
	return s.getAdmittedContext(ctx, key, admit, false)
}

func (s *Snapshot) getAdmittedContext(ctx context.Context, key []byte, admit func(int64) error, useCache bool) ([]byte, error) {
	if admit == nil {
		return nil, operationError("get", "admission", fmt.Errorf("tarp: nil value admission callback"))
	}
	return s.getContext(ctx, key, nil, admit, useCache)
}

// A nil dst requests an owned result; a non-nil dst requests append, even to a nil slice.
func (s *Snapshot) getContext(ctx context.Context, key []byte, dst *[]byte, admit func(int64) error, useCache bool) ([]byte, error) {
	if err := s.acquire(); err != nil {
		return nil, err
	}
	defer s.release()

	db := s.db
	if err := db.admit(); err != nil {
		return nil, err
	}
	dbAdmitted := true
	defer func() {
		if dbAdmitted {
			db.done()
		}
	}()

	if ctx == nil {
		return nil, validContextError("get")
	}
	if len(key) == 0 {
		return nil, ErrEmptyKey
	}
	if err := ctx.Err(); err != nil {
		return nil, operationError("get", "context", err)
	}

	db.state.Lock()
	if err := db.health(); err != nil {
		db.state.Unlock()
		return nil, err
	}
	sameRevision := db.revision == s.revision
	if sameRevision {
		if admit == nil {
			if value, ok := db.cache.Get(key); ok {
				countLookup(&db.stats.ValueCache.Hits)
				db.state.Unlock()
				return snapshotReadResult(value, dst, true), nil
			}
		}
		if int64(len(key)) > db.opts.MaxRecordBytes-format.RecordHeaderBytes {
			countLookup(&db.stats.MissingKeyLookups)
			db.state.Unlock()
			return nil, ErrNotFound
		}
	}
	db.state.Unlock()

	if int64(len(key)) > db.opts.MaxRecordBytes-format.RecordHeaderBytes {
		return nil, ErrNotFound
	}

	k := string(key)
	addr, found, err := s.view.Lookup(k)
	if err != nil {
		db.poison(err)
		return nil, operationError("get", "index", err)
	}
	if !found {
		if sameRevision {
			db.state.Lock()
			if db.revision == s.revision {
				countLookup(&db.stats.MissingKeyLookups)
			}
			db.state.Unlock()
		}
		return nil, ErrNotFound
	}
	if admit != nil {
		if err := ctx.Err(); err != nil {
			return nil, operationError("get", "context", err)
		}
		// Verify the indexed width against what ReadValue can allocate
		// after its exact record and key length checks.
		headerAndKey := int64(format.RecordHeaderBytes) + int64(len(k))
		if addr.RecordBytes < headerAndKey || addr.RecordBytes > db.opts.MaxRecordBytes ||
			addr.ValueBytes != addr.RecordBytes-headerAndKey {
			err := fmt.Errorf("%w: invalid indexed value length", format.ErrCorrupt)
			db.poison(err)
			return nil, operationError("get", "index", err)
		}
		// Keep the Snapshot pin, and let Close or other DB operations
		// proceed even while the caller decides about its reservation.
		db.done()
		dbAdmitted = false
		if err := admit(addr.ValueBytes); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, operationError("get", "context", err)
		}
		if err := db.admit(); err != nil {
			return nil, err
		}
		dbAdmitted = true
	}
	if sameRevision && useCache {
		db.state.Lock()
		if db.revision == s.revision {
			if admit != nil {
				if value, ok := db.cache.Get([]byte(k)); ok {
					countLookup(&db.stats.ValueCache.Hits)
					db.state.Unlock()
					// A current cache entry must describe the same address.
					if int64(len(value)) != addr.ValueBytes {
						err := fmt.Errorf("%w: cache value length differs from index", format.ErrCorrupt)
						db.poison(err)
						return nil, operationError("get", "cache", err)
					}
					return snapshotReadResult(value, dst, true), nil
				}
			}
			countLookup(&db.stats.ValueCache.Misses)
		}
		db.state.Unlock()
	}

	segment := s.segments.files[addr.FileID]
	if segment == nil {
		err := missingDataSegment(addr.FileID)
		db.poison(err)
		return nil, operationError("get", "index", err)
	}

	value, err := db.store.ReadContext(ctx, storage.At(segment, addr), k)
	if err != nil {
		if err == ctx.Err() {
			return nil, operationError("get", "context", err)
		}
		db.readFailure(err)
		return nil, operationError("get", "read", err)
	}

	if err := ctx.Err(); err != nil {
		return nil, operationError("get", "context", err)
	}
	db.state.Lock()
	if err := db.health(); err != nil {
		db.state.Unlock()
		return nil, err
	}
	cached := admit == nil && db.revision == s.revision
	if cached {
		db.cache.Put(k, value)
	}
	db.state.Unlock()
	return snapshotReadResult(value, dst, cached), nil
}

func snapshotReadResult(value []byte, dst *[]byte, cached bool) []byte {
	if dst != nil {
		return append(*dst, value...)
	}
	if cached {
		return bytes.Clone(value)
	}
	return value
}

// BatchGet reads keys from this snapshot in input order.
func (s *Snapshot) BatchGet(keys [][]byte) ([]BatchResult, error) {
	if err := s.acquire(); err != nil {
		return nil, err
	}
	defer s.release()

	db := s.db
	if err := db.admit(); err != nil {
		return nil, err
	}
	defer db.done()

	if err := CheckBatchCount(len(keys), MaxBatchGetEntries); err != nil {
		return nil, err
	}
	for i, key := range keys {
		if err := CheckBatchKey("BatchGet", i, key); err != nil {
			return nil, err
		}
	}
	return s.readBatch(keys)
}

// BatchGetPrepared reads pre-validated encoded keys from this snapshot.
func (s *Snapshot) BatchGetPrepared(keys [][]byte) ([]BatchResult, error) {
	if err := s.acquire(); err != nil {
		return nil, err
	}
	defer s.release()

	db := s.db
	if err := db.admit(); err != nil {
		return nil, err
	}
	defer db.done()

	return s.readBatch(keys)
}

func (s *Snapshot) readBatch(keys [][]byte) ([]BatchResult, error) {
	db := s.db
	results := make([]BatchResult, len(keys))
	if len(keys) == 0 {
		return db.finishBatchRead(keys, results, nil)
	}

	db.state.Lock()
	if err := db.health(); err != nil {
		db.state.Unlock()
		return nil, err
	}
	var hits, uncached int
	sameRevision := db.revision == s.revision
	if sameRevision {
		hits, uncached = db.peekBatch(keys, results, false)
		if uncached == 0 {
			err := checkBatchGetValueBytes(len(keys), db.opts.MaxBatchGetValueBytes, s.maxSeenValueBytes, func(i int) int64 {
				return int64(len(results[i].Value))
			})
			if err == nil {
				db.batchCounts(hits, 0, 0, len(keys)-hits)
			}
			db.state.Unlock()
			if err != nil {
				return nil, err
			}
			return db.finishBatchRead(keys, results, nil)
		}
	} else {
		uncached = len(keys)
	}
	db.state.Unlock()

	plan, err := db.planIndexedBatch(s.view, s.segments.files, keys, results, uncached, s.maxSeenValueBytes)
	if err != nil {
		return nil, err
	}
	if sameRevision {
		db.state.Lock()
		if db.revision == s.revision {
			db.batchCounts(hits, plan.misses, plan.distinct-plan.misses, len(keys)-plan.distinct-hits)
		}
		db.state.Unlock()
	}
	return db.finishBatchRead(keys, results, plan.reads)
}

// Scan yields all entries in this snapshot.
func (s *Snapshot) Scan(ctx context.Context) iter.Seq2[Entry, error] {
	return s.ScanPrefix(ctx, nil)
}

// ScanPrefix yields entries in this snapshot whose encoded key starts with encodedPrefix.
func (s *Snapshot) ScanPrefix(ctx context.Context, encodedPrefix []byte) iter.Seq2[Entry, error] {
	return s.db.scanEntries(ctx, s, index.PrefixScan(encodedPrefix))
}

// ScanRange yields entries in [lower, upper) in strictly ascending or descending
// bytewise lexicographic order from this snapshot.
func (s *Snapshot) ScanRange(ctx context.Context, lower, upper []byte, reverse bool) iter.Seq2[Entry, error] {
	return s.db.scanEntries(ctx, s, index.OrderedScan(lower, upper, reverse))
}

// Keys yields all keys in this snapshot without reading DATA segments.
func (s *Snapshot) Keys(ctx context.Context) iter.Seq2[[]byte, error] {
	return s.KeysPrefix(ctx, nil)
}

// KeysPrefix yields keys in this snapshot matching encodedPrefix without reading DATA segments.
func (s *Snapshot) KeysPrefix(ctx context.Context, encodedPrefix []byte) iter.Seq2[[]byte, error] {
	return s.db.scanKeys(ctx, s, index.PrefixScan(encodedPrefix))
}

// KeysRange yields keys in [lower, upper) in strictly ascending or descending
// bytewise lexicographic order from this snapshot without reading DATA segments.
func (s *Snapshot) KeysRange(ctx context.Context, lower, upper []byte, reverse bool) iter.Seq2[[]byte, error] {
	return s.db.scanKeys(ctx, s, index.OrderedScan(lower, upper, reverse))
}

// KeysRangeWithAdmission gates ordered owned keys before copying.
func (s *Snapshot) KeysRangeWithAdmission(ctx context.Context, lower, upper []byte, reverse bool, admit func(int) error) iter.Seq2[[]byte, error] {
	if admit == nil {
		return func(yield func([]byte, error) bool) {
			yield(nil, operationError("keys", "admission", fmt.Errorf("tarp: nil key admission callback")))
		}
	}
	return s.db.scanAdmittedKeys(ctx, s, index.OrderedScan(lower, upper, reverse), admit)
}

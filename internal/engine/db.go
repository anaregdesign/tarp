package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/anaregdesign/tarp/internal/cache"
	"github.com/anaregdesign/tarp/internal/commitstats"
	"github.com/anaregdesign/tarp/internal/entrysize"
	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/index"
	"github.com/anaregdesign/tarp/internal/index/btree"
	"github.com/anaregdesign/tarp/internal/platform"
	"github.com/anaregdesign/tarp/internal/storage"
)

type failure struct{ err error }

// Hooks observes engine events for deterministic tests and measurement drivers.
// Set hooks before starting the operations that use them.
type Hooks struct {
	// CleanerStart gates the automatic cleaner until the channel closes.
	CleanerStart <-chan struct{}
	// ParityStart gates the automatic parity worker until the channel closes.
	ParityStart <-chan struct{}
	// PutCopied counts key and value bytes copied for the index and cache.
	PutCopied func(keyBytes, valueBytes int)
	// WriterWait observes a mutation before (false) and after (true) acquiring the writer gate.
	WriterWait func(acquired bool)
}

// DB owns its directory until Close finishes. Do not copy a DB.
type DB struct {
	opts   Options
	store  *storage.Store
	writer engineMutex
	state  engineMutex
	keys   index.Backend
	// indexGate coordinates point/batch lookup and DATA segment pin acquisition with publication.
	// Neither DATA reads nor caller callbacks run under this lock.
	indexGate sync.RWMutex
	segments  map[uint64]*storage.DataSegment
	revision  uint64 // protected by state
	cache     valueCache
	failed    atomic.Pointer[failure]

	life             engineMutex
	cond             *sync.Cond
	active           int
	closing          bool
	closed           chan struct{}
	closeErr         error
	backup           atomic.Bool
	manualCheckpoint atomic.Bool // Compact or CheckpointIndex has reserved the maintenance slot.

	// Keep the snapshot after the fields shared by Get and lifecycle admission.
	// Its placement affects parallel cache-hit throughput.
	stats Stats // guarded by state

	resident            index.ResidentLookup // usable under state, which excludes index publication
	batchReadSlots      chan struct{}        // shared by BatchGet calls on this DB
	fastSmallBatchReads atomic.Bool          // last sampled small DATA reads completed quickly
	hooks               *Hooks

	// Upper bound on live encoded value lengths, guarded by state. Deleting or
	// shrinking a value can leave it high until the next Open.
	maxSeenValueBytes int64
	publishedSeq      uint64 // LastUserSequence matching the published index, guarded by state.

	// Only Compact sets or clears this under writer while it owns the cleaner
	// gate. indexGate guards the staged keys during that interval.
	memoryRemap *memoryCheckpointRemap
	// Protected by writer. Selected DATA accounting can be incomplete until
	// relocation finishes after a checkpoint or cleaning publication.
	layoutRemapping   bool
	reserveMutated    bool   // Writer gate; no further reserved work on this handle.
	mixedReserveLimit uint32 // Immutable input limit; zero is not mixed enrollment.

	// Keep the workers last so their growth cannot shift the fields used by Get.
	readSegments scanSegmentSets
	parity       parityWorker
	cleaner      cleaner
	staging      atomic.Bool // one ApplyStaged spool per DB
	commitStats  *commitstats.Recorder
}

// Open creates or reopens a database and starts automatic incremental compaction.
// The parent directory must exist.
// Incompatible smaller limits do not truncate or clean existing data.
func Open(dir string, opts Options) (*DB, error) {
	return OpenContext(context.Background(), dir, opts, false)
}

// OpenContext optionally requires an initialized database.
func OpenContext(ctx context.Context, dir string, opts Options, existingOnly bool) (*DB, error) {
	return openDB(ctx, dir, opts, existingOnly, false, nil, nil)
}

func OpenEnrolledFull(ctx context.Context, dir string, opts Options) (*DB, error) {
	return openDB(ctx, dir, opts, true, true, nil, nil)
}

// OpenWithIO attaches storage event hooks before recovery and worker startup.
func OpenWithIO(dir string, opts Options, fs *storage.IO) (*DB, error) {
	return OpenWithHooks(dir, opts, fs, nil)
}

// OpenWithHooks attaches engine and storage hooks before the first worker pass.
func OpenWithHooks(dir string, opts Options, fs *storage.IO, hooks *Hooks) (*DB, error) {
	return openDB(context.Background(), dir, opts, false, false, fs, hooks)
}

func openDB(ctx context.Context, dir string, opts Options, existingOnly, requireRecovery bool, fs *storage.IO, hooks *Hooks) (*DB, error) {
	if ctx == nil {
		return nil, validContextError("open")
	}
	if err := ctx.Err(); err != nil {
		return nil, operationError("open", "context", err)
	}
	opts, err := opts.normalized()
	if err != nil {
		return nil, err
	}
	if requireRecovery && !opts.RecoveryCapacity.Enabled() {
		return nil, operationError("open", "options", fmt.Errorf("%w: supply the selected RecoveryCapacity limits", ErrRecoveryCapacity))
	}
	s, keys, err := openStore(ctx, dir, opts, existingOnly, fs, requireRecovery)
	if err != nil {
		return nil, operationError("open", "recovery", err)
	}
	vc, err := openValueCache(opts)
	if err != nil {
		_ = keys.Close()
		_ = s.Close()
		return nil, err
	}
	db := newOpenedDB(opts, s, keys, vc, hooks)
	// Finish Open once it has durably initialized or enrolled the directory.
	if err := ctx.Err(); err != nil && !s.Created && !s.EnrolledRecovery {
		vc.Close()
		return nil, operationError("open", "recovery", errors.Join(err, keys.Close(), s.Close()))
	}
	db.startMaintenance()
	return db, nil
}

func openValueCache(opts Options) (valueCache, error) {
	if opts.CachePool != nil {
		space, err := opts.CachePool.openValueSpace()
		if err != nil {
			return valueCache{}, err
		}
		return valueCache{shared: space}, nil
	}
	return valueCache{local: cache.New(opts.ValueCacheBudgetBytes)}, nil
}

func newOpenedDB(opts Options, s *storage.Store, keys index.Backend, vc valueCache, hooks *Hooks) *DB {
	db := &DB{opts: opts, store: s, keys: keys, segments: make(map[uint64]*storage.DataSegment), cache: vc, closed: make(chan struct{}), hooks: hooks}
	db.mixedReserveLimit = s.Current.Reserve.BatchRecords
	if opts.CommitTelemetry {
		db.commitStats = new(commitstats.Recorder)
	}
	db.resident, _ = keys.(index.ResidentLookup)
	db.batchReadSlots = make(chan struct{}, opts.BatchGetReadConcurrency)
	db.cond = sync.NewCond(&db.life)
	for id, f := range s.Segments {
		if live := f.LiveBytes.Load(); live != 0 {
			db.segments[id] = f
			db.stats.LiveRecordBytes += uint64(live)
		}
	}
	db.maxSeenValueBytes = s.LargestLiveValueBytes
	db.publishedSeq = s.Current.LastUserSequence
	db.stats.LiveKeys = uint64(keys.Count())
	db.initDataStats()
	s.ReaderRetainsData = db.readSegments.retains
	return db
}

func openStore(ctx context.Context, dir string, opts Options, existingOnly bool, fs *storage.IO, requireRecovery bool) (*storage.Store, index.Backend, error) {
	cfg := storage.Config{
		IndexedOpen:    opts.OpenValidation == Indexed,
		MaxRecordBytes: opts.MaxRecordBytes, TargetSegmentBytes: opts.TargetSegmentBytes, Handles: opts.ReadFileHandles,
		RecoveryCapacity: opts.RecoveryCapacity, RequireRecoveryEnrollment: requireRecovery,
	}
	return storage.OpenIndexed(ctx, dir, cfg, existingOnly, fs, func(s *storage.Store) (index.Backend, error) {
		if open := s.RecoveryScratch(); open != nil {
			pageSpace, err := opts.CachePool.openPageSpace()
			if err != nil {
				return nil, err
			}
			return btree.NewWithScratchWithPool(opts.BTreeMemoryBudgetBytes/2, open, pageSpace)
		}
		return openForegroundIndex(s, opts.IndexMode, opts.BTreeMemoryBudgetBytes/2, opts.CachePool)
	}, opts.importCheckpoint, opts.fastCheckpointImporter())
}

func (db *DB) health() error {
	if f := db.failed.Load(); f != nil {
		return errors.Join(ErrUnhealthy, f.err)
	}
	return nil
}

func (db *DB) poison(err error) { db.failed.CompareAndSwap(nil, &failure{err: publicCause(err)}) }

// Unavailable immutable DATA and descriptor exhaustion are reported to their
// caller while the index and the writer's commit frontier remain usable.
func (db *DB) readFailure(err error) {
	if !storage.IsDataUnavailable(err) && !storage.IsReadDescriptorPressure(err) {
		db.poison(err)
	}
}

func (db *DB) admit() error {
	db.life.Lock()
	defer db.life.Unlock()
	if db.closing {
		return ErrClosed
	}
	if err := db.health(); err != nil {
		return err
	}
	db.active++
	return nil
}

func (db *DB) done() {
	db.life.Lock()
	db.active--
	if db.active == 0 {
		db.cond.Broadcast()
	}
	db.life.Unlock()
}

// countLookup records one classified key probe while the caller holds state.
func countLookup(counter *uint64) {
	if *counter < math.MaxUint64 {
		*counter++
	}
}

// Get returns an independently owned value, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	return db.GetContext(context.Background(), key)
}

// GetContext reads a live key and allows ctx to cancel a wait for DATA repair.
func (db *DB) GetContext(ctx context.Context, key []byte) ([]byte, error) {
	if err := db.admit(); err != nil {
		return nil, err
	}
	defer db.done()
	if ctx == nil {
		return nil, validContextError("get")
	}
	if len(key) == 0 {
		return nil, ErrEmptyKey
	}
	for first := true; ; first = false {
		if err := ctx.Err(); err != nil {
			return nil, operationError("get", "context", err)
		}
		db.state.Lock()
		if err := db.health(); err != nil {
			db.state.Unlock()
			return nil, err
		}
		if value, ok := db.cache.Get(key); ok {
			if first {
				countLookup(&db.stats.ValueCache.Hits)
			}
			db.state.Unlock()
			return bytes.Clone(value), nil
		}
		if int64(len(key)) > db.opts.MaxRecordBytes-format.RecordHeaderBytes {
			if first {
				countLookup(&db.stats.MissingKeyLookups)
			}
			db.state.Unlock()
			return nil, ErrNotFound
		}
		var loc storage.Location
		var found bool
		if db.resident != nil {
			addr, ok := db.resident.LookupResident(key)
			if ok {
				segment := db.segments[addr.FileID]
				if segment == nil {
					err := missingDataSegment(addr.FileID)
					db.poison(err)
					db.state.Unlock()
					return nil, operationError("get", "index", err)
				}
				loc = storage.At(segment, addr)
			}
			found = ok
		} else {
			db.state.Unlock()
			db.indexGate.RLock()
			var err error
			loc, found, err = db.locationLocked(string(key))
			if err != nil {
				db.indexGate.RUnlock()
				return nil, err
			}
			db.state.Lock()
			db.indexGate.RUnlock()
		}
		if first {
			if found {
				countLookup(&db.stats.ValueCache.Misses)
			} else {
				countLookup(&db.stats.MissingKeyLookups)
			}
		}
		revision := db.revision
		if found {
			loc.Segment.Pin()
		}
		db.state.Unlock()
		if !found {
			return nil, ErrNotFound
		}
		k := string(key)
		value, err := db.store.ReadContext(ctx, loc, k)
		loc.Segment.Unpin()
		if db.cleaner.pinned.Load() {
			db.notifyCleaner()
		}
		if err != nil {
			if err == ctx.Err() {
				return nil, operationError("get", "context", err)
			}
			if storage.IsDataUnavailable(err) {
				// A writer may have replaced or deleted this key while the
				// read was trying to reconstruct the old immutable file.
				current, exists, lookupErr := db.lookupLocation(k)
				if lookupErr != nil {
					return nil, lookupErr
				}
				if !exists || current != loc {
					continue
				}
			} else {
				db.readFailure(err)
			}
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
		if db.revision == revision {
			db.cache.Put(k, value)
			db.state.Unlock()
			return bytes.Clone(value), nil
		}
		db.state.Unlock()
		db.indexGate.RLock()
		current, found, err := db.locationLocked(k)
		if err != nil {
			db.indexGate.RUnlock()
			return nil, err
		}
		if !found || current.Sequence != loc.Sequence {
			db.indexGate.RUnlock()
			continue
		}
		db.state.Lock()
		err = db.health()
		if err == nil {
			db.cache.Put(k, value)
		}
		db.state.Unlock()
		db.indexGate.RUnlock()
		if err != nil {
			return nil, err
		}
		return bytes.Clone(value), nil
	}
}

// Put durably upserts one value. A single oversized entry is rejected before
// changing files, the old value or cache recency. Full caches evict exact LRU.
func (db *DB) Put(key, value []byte) (result error) {
	if err := db.admit(); err != nil {
		return err
	}
	defer db.done()
	var timing commitstats.Attempt
	attempt := db.startCommit(&timing)
	defer func() { db.finishCommit(attempt, result) }()
	if err := db.opts.checkSize(uint64(len(key)), uint64(len(value))); err != nil {
		return err
	}
	return db.mutate(format.Put, key, value, attempt)
}

// Delete durably removes one key. Missing keys return ErrNotFound without a write.
func (db *DB) Delete(key []byte) (result error) {
	if err := db.admit(); err != nil {
		return err
	}
	defer db.done()
	var timing commitstats.Attempt
	attempt := db.startCommit(&timing)
	defer func() { db.finishCommit(attempt, result) }()
	if len(key) == 0 {
		return ErrEmptyKey
	}
	return db.mutate(format.Delete, key, nil, attempt)
}

type writeCut struct {
	active uint64
	sealed int
}

// lockMutation notifies automatic maintenance of queued writers and captures
// the selected layout under the writer gate.
func (db *DB) lockMutation(attempt *commitstats.Attempt, reserved bool) writeCut {
	db.cleaner.writers.Add(1)
	hooks := db.hooks
	if hooks != nil && hooks.WriterWait != nil {
		hooks.WriterWait(false)
	}
	attempt.Begin(commitstats.WriterWait)
	db.writer.Lock()
	if !reserved && db.store.ReservedPublicationEnabled() {
		db.reserveMutated = true
	}
	attempt.Begin(commitstats.Prepare)
	if hooks != nil && hooks.WriterWait != nil {
		hooks.WriterWait(true)
	}
	return writeCut{active: db.store.Current.ActiveID, sealed: db.store.CatalogEntries().Len()}
}

func (db *DB) unlockMutation(before writeCut, invalidatedSealed bool) {
	rotated := before.active != db.store.Current.ActiveID
	if db.store.CatalogEntries().Len() > before.sealed {
		db.cleanerSealed()
	}
	if db.memoryRemap != nil {
		db.indexGate.Lock()
		clear(db.memoryRemap.staged)
		db.indexGate.Unlock()
	}
	db.writer.Unlock()
	if db.cleaner.writers.Add(-1) == 0 {
		db.resumeCleaner()
	}
	if rotated {
		db.notifyParity()
	}
	if rotated || invalidatedSealed {
		db.notifyCleaner()
	}
}

func (db *DB) mutate(kind uint8, key, value []byte, attempt *commitstats.Attempt) error {
	op := "put"
	if kind == format.Delete {
		op = "delete"
	}
	before := db.lockMutation(attempt, false)
	invalidatedSealed := false
	defer func() { db.unlockMutation(before, invalidatedSealed) }()
	defer attempt.Stop()
	if err := db.health(); err != nil {
		return err
	}
	tx := db.keys.Begin()
	finished := false
	defer func() {
		if !finished {
			tx.Abort()
		}
	}()
	entry := ownedMutation{key: string(key)}
	var old storage.Location
	prepare := func(loc storage.Location) error {
		var err error
		old, err = db.stage(tx, kind, entry.key, loc)
		return err
	}
	if kind == format.Delete {
		if err := prepare(storage.Location{}); err != nil {
			if errors.Is(err, ErrNotFound) {
				return ErrNotFound
			}
			return operationError(op, "index-prepare", err)
		}
		prepare = nil
	}
	if err := db.checkWriteReserve(op, entrysize.RecordBytes(uint64(len(key)), uint64(len(value)))); err != nil {
		return err
	}
	loc, err := db.store.AppendPrepared(kind, key, value, db.health, prepare, attempt)
	if err != nil {
		db.storageFailure(err)
		return operationError(op, "commit", err)
	}
	attempt.SetOutcome(commitstats.Committed)
	attempt.Begin(commitstats.MemoryPublication)
	db.copyPutValue(kind, &entry, value)
	db.indexGate.Lock()
	defer db.indexGate.Unlock()
	db.state.Lock()
	defer db.state.Unlock()
	if err := db.health(); err != nil {
		return &OpError{Operation: op, Phase: "memory-publication", Outcome: Committed, Err: err}
	}
	tx.Commit()
	finished = true
	invalidatedSealed = db.applyMutation(kind, entry, loc, old)
	db.countWriteCommit(uint64(db.store.CatalogEntries().Len() - before.sealed))
	return nil
}

// countWriteCommit runs once per published single or batch write under state.
func (db *DB) countWriteCommit(addedSegments uint64) {
	db.revision++
	db.publishedSeq = db.store.Current.LastUserSequence
	db.stats.WriteCommits++
	db.stats.SelectedSegments += addedSegments
	db.stats.SelectedDataBytes += addedSegments * format.SegmentHeaderBytes
}

type ownedMutation struct {
	key   string
	value []byte
}

// The index and Value LRU share the owned key. Copy the value after the append.
func (db *DB) copyPutValue(kind uint8, entry *ownedMutation, value []byte) {
	if kind == format.Put {
		entry.value = bytes.Clone(value)
		if hooks := db.hooks; hooks != nil && hooks.PutCopied != nil {
			hooks.PutCopied(len(entry.key), len(value))
		}
	}
}

// applyMutation requires the state lock and reports obsolete data in a sealed file.
func (db *DB) applyMutation(kind uint8, entry ownedMutation, loc, old storage.Location) bool {
	invalidatedSealed := false
	if old.Segment != nil {
		invalidatedSealed = old.Segment != loc.Segment
		old.Segment.LiveBytes.Add(-old.RecordBytes)
		if invalidatedSealed {
			q := &db.cleaner.candidates
			q.changed(q.files[old.Segment.ID], old.Segment, db.opts.TargetSegmentBytes)
		}
		db.stats.LiveRecordBytes -= uint64(old.RecordBytes)
		if kind == format.Delete || old.Segment != loc.Segment {
			db.dropLocation(old.Segment)
		}
	}
	if kind == format.Delete {
		loc.Segment.DeleteBytes.Add(loc.RecordBytes)
		db.stats.TombstoneBytes += uint64(loc.RecordBytes)
		db.stats.LiveKeys--
		db.cache.Delete(entry.key)
	} else {
		if old.Segment == nil {
			db.stats.LiveKeys++
		}
		if old.Segment != loc.Segment {
			db.addLocation(loc.Segment)
		}
		loc.Segment.LiveBytes.Add(loc.RecordBytes)
		db.stats.LiveRecordBytes += uint64(loc.RecordBytes)
		if loc.ValueBytes > db.maxSeenValueBytes {
			db.maxSeenValueBytes = loc.ValueBytes
		}
		db.cache.Put(entry.key, entry.value)
	}
	db.stats.WrittenRecords++
	db.stats.SelectedDataBytes += uint64(loc.RecordBytes)
	return invalidatedSealed
}

// Close rejects new calls, waits for admitted calls and releases ownership last.
// Repeated/concurrent calls return the same cached result. It can wait for a
// slow maintenance destination; give Backup/Compact cancellable contexts.
func (db *DB) Close() error {
	db.life.Lock()
	if db.closing {
		done := db.closed
		db.life.Unlock()
		<-done
		return db.closeErr
	}
	db.closing = true
	db.cleaner.cancel()
	db.parity.cancel()
	for db.active != 0 {
		db.cond.Wait()
	}
	db.life.Unlock()
	<-db.cleaner.done
	<-db.parity.done
	var checkpointErr error
	var parityErr error
	if !db.store.ProtectedRecovery() {
		if db.opts.IndexMode == IndexBTree && db.health() == nil {
			checkpointErr = db.checkpointIndex(context.Background(), "checkpoint index", false, true)
		}
		if db.health() == nil {
			if err := db.protectSealed(context.Background(), nil); err != nil {
				parityErr = operationError("close", "protect parity", err)
			}
		}
	}
	db.releaseCleanerCandidates()
	// Close still releases ownership and never changes committed writes.
	// Report any selected DATA damage even when its sidecar was already built.
	var unavailable []error
	for entry := range db.store.CatalogEntries().All() {
		if entry.HasPhysicalFile() {
			if err := db.store.Segments[entry.ID].UnavailableData(); err != nil {
				unavailable = append(unavailable, err)
			}
		}
	}
	for _, segment := range db.segments {
		segment.LiveKeys.Store(0)
	}
	db.state.Lock()
	db.readStatsLocked(&db.stats)
	cacheToClose := db.cache
	db.segments, db.cache = nil, valueCache{}
	db.readSegments.clear()
	db.state.Unlock()
	cacheToClose.Close()
	err := publicCause(errors.Join(checkpointErr, parityErr, errors.Join(unavailable...), db.keys.Close(), db.store.Close()))
	if f := db.failed.Load(); f != nil {
		err = errors.Join(f.err, err)
	}
	db.life.Lock()
	db.closeErr = err
	close(db.closed)
	db.life.Unlock()
	return err
}

func publicCause(err error) error {
	if err == nil {
		return nil
	}
	if storage.IsDataUnavailable(err) {
		return &localizedReadError{cause: err}
	}
	var repaired *storage.UncertainReadRepair
	if errors.As(err, &repaired) && !errors.Is(err, ErrCommitUncertain) {
		var fault *storage.Fault
		if errors.As(repaired, &fault) {
			err = &OpError{Operation: "repair DATA", Phase: fault.Phase, Outcome: Unknown, Err: err}
		}
	}
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		err = errors.Join(ErrNoSpace, err)
	}
	var incompatible *storage.CompatibilityError
	if errors.As(err, &incompatible) {
		return errors.Join(&CompatibilityError{RequiredMaxRecordBytes: incompatible.RequiredMaxRecordBytes}, err)
	}
	switch {
	case errors.Is(err, format.ErrCorrupt):
		return errors.Join(ErrCorrupt, err)
	case errors.Is(err, format.ErrUnsupported):
		return errors.Join(ErrUnsupportedFormat, err)
	case errors.Is(err, platform.ErrLocked):
		return errors.Join(ErrLocked, err)
	case errors.Is(err, platform.ErrUnsupported):
		return errors.Join(ErrUnsupportedPlatform, err)
	default:
		return err
	}
}

func operationError(op, phase string, err error) *OpError {
	outcome := NotApplied
	if fault := operationFault(err); fault != nil {
		phase, outcome = fault.Phase, fault.Outcome
	}
	return &OpError{Operation: op, Phase: phase, Outcome: outcome, Err: publicCause(err)}
}

// A physical repair can be uncertain before the requested operation publishes.
// Preserve its nested error and look for the requested operation's own fault.
func operationFault(err error) *storage.Fault {
	for err != nil {
		switch e := err.(type) {
		case *storage.UncertainReadRepair:
			return nil
		case *storage.Fault:
			return e
		case interface{ Unwrap() []error }:
			for _, cause := range e.Unwrap() {
				if fault := operationFault(cause); fault != nil {
					return fault
				}
			}
			return nil
		}
		err = errors.Unwrap(err)
	}
	return nil
}

func validContextError(op string) error {
	return &OpError{Operation: op, Phase: "context", Outcome: NotApplied, Err: fmt.Errorf("tarp: nil context")}
}

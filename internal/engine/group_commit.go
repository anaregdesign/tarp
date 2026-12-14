package engine

import (
	"sync"

	"github.com/anaregdesign/tarp/internal/commitstats"
	"github.com/anaregdesign/tarp/internal/entrysize"
	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/storage"
)

// Bound shared work, independent of the maximum legal size of a single call.
// Admission blocks callers when the FIFO is full. Their slices remain borrowed.
const (
	maxQueuedCalls  = 128
	maxGroupCalls   = 64
	maxGroupRecords = 4096
	maxGroupBytes   = 4 << 20
)

type commitQueue struct {
	mu      sync.Mutex
	room    *sync.Cond
	active  bool
	pending []*commitRequest
}

// A caller either becomes the next group leader or receives its result from
// an earlier leader. No worker goroutine or sleep on the uncontended path.
type commitRequest struct {
	op                          string
	single                      storage.MixedEntry
	batch                       PreparedBatch
	mixed                       PreparedMixedBatch
	attempt                     *commitstats.Attempt
	turn                        chan bool
	err                         error
	writes, resolved, dependent bool
}

func (r *commitRequest) count() int {
	if r.mixed.db != nil {
		return len(r.mixed.records)
	}
	if r.batch.db != nil {
		return len(r.batch.records)
	}
	return 1
}

func (r *commitRequest) item(i int) mixedBatchItem {
	if r.mixed.db != nil {
		if r.mixed.order != nil {
			i = int(r.mixed.order[i]) - 1
		}
		return r.mixed.records[i]
	}
	rec := r.single
	if r.batch.db != nil {
		e := r.batch.records[i]
		rec = storage.MixedEntry{Kind: r.batch.kind, Key: e.Key, Value: e.Value}
	}
	return mixedBatchItem{record: rec, key: string(rec.Key), inputIndex: i}
}

// Reserve the worst case. A large mixed call may fit after missing Deletes
// are elided and must always be allowed to try by itself.
func (r *commitRequest) charge() uint64 {
	if r.batch.db != nil {
		return r.batch.bytes
	}
	if r.mixed.db == nil {
		return entrysize.RecordBytes(uint64(len(r.single.Key)), uint64(len(r.single.Value)))
	}
	var size uint64
	for _, m := range r.mixed.records {
		size += entrysize.RecordBytes(uint64(len(m.record.Key)), uint64(len(m.record.Value)))
		if size > maxGroupBytes {
			break
		}
	}
	return size
}

func (q *commitQueue) enter(r *commitRequest) bool {
	q.mu.Lock()
	if !q.active {
		q.active = true
		q.mu.Unlock()
		return true
	}
	if q.room == nil {
		q.room = sync.NewCond(&q.mu)
	}
	for len(q.pending) >= maxQueuedCalls {
		q.room.Wait()
	}
	if !q.active {
		q.active = true
		q.mu.Unlock()
		return true
	}
	r.turn = make(chan bool, 1)
	q.pending = append(q.pending, r)
	q.mu.Unlock()
	return <-r.turn
}

// The head of the queue holds exclusive leadership. Select one bounded FIFO
// prefix, then release the lock before touching the index or the filesystem.
func (q *commitQueue) take(head *commitRequest, limit uint64) []*commitRequest {
	q.mu.Lock()
	defer q.mu.Unlock()
	group := []*commitRequest{head}
	if len(q.pending) == 0 || head.count() >= maxGroupRecords {
		return group
	}
	remaining := maxGroupRecords - head.count()
	used := head.charge()
	for _, next := range q.pending {
		if len(group) == maxGroupCalls || next.count() > remaining || used > limit {
			break
		}
		charge := next.charge()
		if charge > limit-used {
			break
		}
		group = append(group, next)
		remaining -= next.count()
		used += charge
	}
	q.remove(len(group) - 1)
	return group
}

func (q *commitQueue) remove(n int) {
	if n == 0 {
		return
	}
	clear(q.pending[:n])
	q.pending = q.pending[n:]
	q.room.Broadcast()
}

func (q *commitQueue) finish(group []*commitRequest) {
	for _, r := range group[1:] {
		r.turn <- false
	}
	q.mu.Lock()
	if len(q.pending) == 0 {
		q.active = false
	} else {
		next := q.pending[0]
		q.remove(1)
		next.turn <- true
	}
	q.mu.Unlock()
}

func (db *DB) submit(r *commitRequest) error {
	r.attempt.Begin(commitstats.WriterWait)
	if !db.commits.enter(r) {
		return r.err
	}
	group := db.commits.take(r, uint64(min(db.opts.TargetSegmentBytes-format.SegmentHeaderBytes, maxGroupBytes)))
	defer db.commits.finish(group)
	if len(group) == 1 {
		if r.single.Kind != 0 {
			return db.mutate(r.single.Kind, r.single.Key, r.single.Value, r.attempt)
		}
		if r.batch.db != nil {
			return r.batch.applySingle(r.attempt)
		}
	}
	for _, other := range group[1:] {
		other.attempt.SetPath(commitstats.JoinedPath)
	}
	err := db.applyGroup(group)
	for _, request := range group {
		if err != nil {
			switch {
			case request.resolved && !request.writes && !request.dependent:
				// A definitive no-op or rejection on the old state.
			case request.resolved && !request.writes:
				// Its result was computed against an unconfirmed predecessor.
				request.err = &OpError{Operation: request.op, Phase: "group-predecessor", Outcome: NotApplied, Err: err}
			default:
				request.err = err
				if op, ok := err.(*OpError); ok {
					copy := *op
					copy.Operation = request.op
					request.err = &copy
				}
			}
		} else if request.writes {
			request.attempt.SetOutcome(commitstats.Committed)
		}
	}
	return r.err
}

type groupChange struct {
	entry    ownedMutation
	previous storage.Location
}

func (db *DB) applyGroup(group []*commitRequest) error {
	lead := group[0]
	attempt := lead.attempt
	previousActive := db.lockMutation(attempt)
	invalidatedSealed := false
	defer func() { db.unlockMutation(previousActive, invalidatedSealed) }()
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

	// Track membership between calls only. Mixed and strict Delete inputs
	// already have distinct keys within one request. BatchPut retains repeats.
	n := 0
	for _, r := range group {
		n += r.count()
	}
	var live map[string]bool
	if len(group) > 1 {
		live = make(map[string]bool, n)
	}
	records := make([]storage.MixedEntry, 0, n)
	changes := make([]groupChange, 0, n)
	var charge, calls uint64
	for _, r := range group {
		start := len(records)
		var used uint64
		for i := 0; i < r.count(); i++ {
			item := r.item(i)
			rec := item.record
			if rec.Kind == format.Delete {
				exists, staged := live[item.key]
				if staged {
					r.dependent = true
				} else {
					var err error
					_, exists, err = tx.Lookup(item.key)
					if err != nil {
						db.poison(err)
						return operationError(lead.op, "index-lookup", err)
					}
				}
				if !exists {
					if r.mixed.db != nil {
						continue
					}
					r.err = ErrNotFound
					if r.batch.db != nil {
						r.err = r.batch.indexMutationError(i, ErrNotFound)
					}
					break
				}
			}
			var err error
			used, err = db.opts.addBatchRecordBytes(item.inputIndex, used, entrysize.RecordBytes(uint64(len(rec.Key)), uint64(len(rec.Value))))
			if err != nil {
				r.err = err
				break
			}
			records = append(records, rec)
			changes = append(changes, groupChange{entry: ownedMutation{key: item.key}})
		}
		r.resolved = true
		if r.err != nil {
			records, changes = records[:start], changes[:start]
			continue
		}
		if len(records) == start {
			continue
		}
		if live != nil {
			for i := start; i < len(records); i++ {
				live[changes[i].entry.key] = records[i].Kind == format.Put
			}
		}
		r.writes = true
		charge += used
		calls++
	}
	if len(records) == 0 {
		return nil
	}
	// Attribute the one physical commit to an actual participant even
	// when a strict Delete at the head failed validation.
	if !lead.writes {
		for _, other := range group[1:] {
			if other.writes {
				attempt.Stop()
				lead = other
				attempt = lead.attempt
				attempt.SetPath(commitstats.NoPath)
				attempt.Begin(commitstats.Prepare)
				defer attempt.Stop()
				break
			}
		}
	}
	if err := db.checkWriteReserve(lead.op, charge); err != nil {
		return err
	}
	prepare := func(i int, loc storage.Location) error {
		old, err := db.stage(tx, records[i].Kind, changes[i].entry.key, loc)
		changes[i].previous = old
		return err
	}
	locations, err := db.store.AppendMixedBatchPrepared(records, db.health, prepare, attempt)
	if err != nil {
		db.storageFailure(err)
		return operationError(lead.op, "commit", err)
	}
	attempt.Begin(commitstats.MemoryPublication)
	for i, rec := range records {
		db.copyPutValue(rec.Kind, &changes[i].entry, rec.Value)
	}
	db.indexGate.Lock()
	defer db.indexGate.Unlock()
	db.state.Lock()
	defer db.state.Unlock()
	if err := db.health(); err != nil {
		return &OpError{Operation: lead.op, Phase: "memory-publication", Outcome: Committed, Err: err}
	}
	tx.Commit()
	finished = true
	for i, c := range changes {
		if db.applyMutation(records[i].Kind, c.entry, locations[i], c.previous) {
			invalidatedSealed = true
		}
	}
	db.countWriteCommit(previousActive)
	db.stats.WriteCommits += calls - 1
	return nil
}

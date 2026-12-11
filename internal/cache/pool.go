package cache

import (
	"errors"
	"fmt"
	"hash/maphash"
	"math"
	"sync"
	"sync/atomic"

	"github.com/anaregdesign/tarp/internal/entrysize"
)

const (
	DefaultPoolBudgetBytes = 256 << 20
	DefaultPoolShards      = 64
	maxPoolShards          = 1024
)

var (
	ErrInvalidPoolOptions = errors.New("invalid cache pool options")
	ErrPoolClosed         = errors.New("cache pool closed")
)

// PoolOptions configures a node-shared clean cache pool across multiple DBs.
type PoolOptions struct {
	TotalBudgetBytes   int64 // Overall byte ceiling across clean values and clean B+tree pages; 0 defaults to 256 MiB when sub-budgets are also 0.
	ValueBudgetBytes   int64 // Clean value sub-cache byte ceiling; 0 derives 75% of TotalBudgetBytes when PageBudgetBytes is also 0.
	PageBudgetBytes    int64 // Clean B+tree page sub-cache byte ceiling; 0 derives 25% of TotalBudgetBytes when ValueBudgetBytes is also 0.
	MaxValueEntryBytes int64 // Optional single value-entry charge cap; 0 admits entries up to the target shard's byte budget.
	Shards             int   // Concurrent LRU shard count; 0 selects up to 64 shards sized to the configured budgets.
}

// PoolMetrics reports a point-in-time snapshot of a Pool.
type PoolMetrics struct {
	TotalBudgetBytes int64
	ValueBudgetBytes int64
	PageBudgetBytes  int64
	ValueBytes       int64
	PageBytes        int64
	ValueEntries     uint64
	ValueHits        uint64
	ValueMisses      uint64
	ValueEvictions   uint64
	PageEntries      uint64
	PageHits         uint64
	PageMisses       uint64
	PageEvictions    uint64
	ActiveDBs        uint64
}

// Pool shares immutable clean value-cache entries and flushed, read-only B+tree
// pages across multiple DB instances while keeping eviction pure in-memory.
type Pool struct {
	seed        maphash.Seed
	totalBudget int64
	valueBudget int64
	pageBudget  int64
	maxEntry    int64
	valueShards []valueShard
	pageShards  []pageShard
	batchHits   atomic.Uint64
	batchMisses atomic.Uint64
	nextID      atomic.Uint64
	activeDBs   atomic.Uint64
	closed      atomic.Bool
}

// ValueBudgetBytes returns the configured clean-value byte ceiling of p.
func (p *Pool) ValueBudgetBytes() int64 {
	if p == nil {
		return 0
	}
	return p.valueBudget
}

// NewPool validates opts and constructs a sharded clean cache pool.
func NewPool(opts PoolOptions) (*Pool, error) {
	if opts.TotalBudgetBytes < 0 || opts.ValueBudgetBytes < 0 || opts.PageBudgetBytes < 0 || opts.MaxValueEntryBytes < 0 {
		return nil, fmt.Errorf("%w: cache pool budgets must be non-negative", ErrInvalidPoolOptions)
	}
	if opts.Shards < 0 || opts.Shards > maxPoolShards {
		return nil, fmt.Errorf("%w: cache pool shards %d outside 0..%d", ErrInvalidPoolOptions, opts.Shards, maxPoolShards)
	}
	total := opts.TotalBudgetBytes
	valueBudget := opts.ValueBudgetBytes
	pageBudget := opts.PageBudgetBytes
	switch {
	case total == 0 && valueBudget == 0 && pageBudget == 0:
		total = DefaultPoolBudgetBytes
		pageBudget = total / 4
		valueBudget = total - pageBudget
	case total > 0 && valueBudget == 0 && pageBudget == 0:
		pageBudget = total / 4
		valueBudget = total - pageBudget
	case total > 0 && valueBudget > 0 && pageBudget == 0:
		if valueBudget > total {
			return nil, fmt.Errorf("%w: ValueBudgetBytes %d exceeds TotalBudgetBytes %d", ErrInvalidPoolOptions, valueBudget, total)
		}
		pageBudget = total - valueBudget
	case total > 0 && valueBudget == 0 && pageBudget > 0:
		if pageBudget > total {
			return nil, fmt.Errorf("%w: PageBudgetBytes %d exceeds TotalBudgetBytes %d", ErrInvalidPoolOptions, pageBudget, total)
		}
		valueBudget = total - pageBudget
	case total > 0:
		if valueBudget > math.MaxInt64-pageBudget || valueBudget+pageBudget != total {
			return nil, fmt.Errorf("%w: ValueBudgetBytes (%d) + PageBudgetBytes (%d) must equal TotalBudgetBytes (%d)", ErrInvalidPoolOptions, valueBudget, pageBudget, total)
		}
	default:
		if valueBudget > math.MaxInt64-pageBudget {
			return nil, fmt.Errorf("%w: ValueBudgetBytes + PageBudgetBytes overflows int64", ErrInvalidPoolOptions)
		}
		total = valueBudget + pageBudget
	}

	shards := opts.Shards
	if shards == 0 {
		shards = DefaultPoolShards
		minSub := total
		if valueBudget > 0 && valueBudget < minSub {
			minSub = valueBudget
		}
		if pageBudget > 0 && pageBudget < minSub {
			minSub = pageBudget
		}
		for shards > 1 && minSub/int64(shards) < 4*PageCharge {
			shards /= 2
		}
	}

	p := &Pool{
		seed:        maphash.MakeSeed(),
		totalBudget: total,
		valueBudget: valueBudget,
		pageBudget:  pageBudget,
		maxEntry:    opts.MaxValueEntryBytes,
		valueShards: make([]valueShard, shards),
		pageShards:  make([]pageShard, shards),
	}
	vBase, vRem := valueBudget/int64(shards), valueBudget%int64(shards)
	pBase, pRem := pageBudget/int64(shards), pageBudget%int64(shards)
	for i := range shards {
		vLimit := vBase
		if int64(i) < vRem {
			vLimit++
		}
		pLimit := pBase
		if int64(i) < pRem {
			pLimit++
		}
		p.valueShards[i].limit = vLimit
		p.valueShards[i].byDB = make(map[uint64]map[string]*poolValueEntry)
		p.pageShards[i].limit = pLimit
		p.pageShards[i].byDB = make(map[uint64]map[uint64]*poolPageEntry)
	}
	return p, nil
}

// Metrics returns an aggregated snapshot across all pool shards.
func (p *Pool) Metrics() PoolMetrics {
	if p == nil {
		return PoolMetrics{}
	}
	m := PoolMetrics{
		TotalBudgetBytes: p.totalBudget,
		ValueBudgetBytes: p.valueBudget,
		PageBudgetBytes:  p.pageBudget,
		ValueHits:        p.batchHits.Load(),
		ValueMisses:      p.batchMisses.Load(),
		ActiveDBs:        p.activeDBs.Load(),
	}
	for i := range p.valueShards {
		s := &p.valueShards[i]
		s.mu.Lock()
		m.ValueBytes += s.used
		m.ValueEntries += s.entries
		m.ValueHits += s.hits
		m.ValueMisses += s.misses
		m.ValueEvictions += s.evictions
		s.mu.Unlock()
	}
	for i := range p.pageShards {
		s := &p.pageShards[i]
		s.mu.Lock()
		m.PageBytes += s.used
		m.PageEntries += s.entries
		m.PageHits += s.hits
		m.PageMisses += s.misses
		m.PageEvictions += s.evictions
		s.mu.Unlock()
	}
	return m
}

// Close marks the pool closed and immediately purges all cached values and pages.
func (p *Pool) Close() {
	if p == nil {
		return
	}
	p.closed.Store(true)
	for i := range p.valueShards {
		s := &p.valueShards[i]
		s.mu.Lock()
		for e := s.head; e != nil; e = e.next {
			e.owner.bytes.Add(-e.charge)
		}
		clear(s.byDB)
		s.head, s.tail = nil, nil
		s.used = 0
		s.entries = 0
		s.mu.Unlock()
	}
	for i := range p.pageShards {
		s := &p.pageShards[i]
		s.mu.Lock()
		for e := s.head; e != nil; e = e.next {
			e.owner.bytes.Add(-PageCharge)
		}
		clear(s.byDB)
		s.head, s.tail = nil, nil
		s.used = 0
		s.entries = 0
		s.mu.Unlock()
	}
}

// IsClosed reports whether Close has been called on p.
func (p *Pool) IsClosed() bool {
	return p != nil && p.closed.Load()
}

// OpenValueSpace registers a fresh monotonic value namespace for one DB.
func (p *Pool) OpenValueSpace() (*PoolValueSpace, error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}
	id := p.nextID.Add(1)
	p.activeDBs.Add(1)
	if p.closed.Load() {
		p.activeDBs.Add(^uint64(0))
		return nil, ErrPoolClosed
	}
	return &PoolValueSpace{pool: p, dbID: id}, nil
}

// OpenPageSpace registers a fresh monotonic clean-page namespace for one B+tree pager.
func (p *Pool) OpenPageSpace() (*PoolPageSpace, error) {
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}
	id := p.nextID.Add(1)
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}
	return &PoolPageSpace{pool: p, spaceID: id}, nil
}

func (p *Pool) valueShardForBytes(dbID uint64, key []byte) *valueShard {
	h := mix64(maphash.Bytes(p.seed, key) ^ mix64(dbID))
	return &p.valueShards[h%uint64(len(p.valueShards))]
}

func (p *Pool) valueShardForString(dbID uint64, key string) *valueShard {
	h := mix64(maphash.String(p.seed, key) ^ mix64(dbID))
	return &p.valueShards[h%uint64(len(p.valueShards))]
}

func (p *Pool) pageShardFor(spaceID, pageID uint64) *pageShard {
	h := mix64(pageID ^ mix64(spaceID))
	return &p.pageShards[h%uint64(len(p.pageShards))]
}

func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func addSat(counter *uint64) {
	if *counter < math.MaxUint64 {
		*counter++
	}
}

func addAtomicSat(counter *atomic.Uint64) {
	for {
		cur := counter.Load()
		if cur == math.MaxUint64 {
			return
		}
		if counter.CompareAndSwap(cur, cur+1) {
			return
		}
	}
}

// PoolValueSpace scopes one DB's clean value-cache entries inside a Pool.
type PoolValueSpace struct {
	pool      *Pool
	dbID      uint64
	bytes     atomic.Int64
	evictions atomic.Uint64
	closed    atomic.Bool
}

func (v *PoolValueSpace) Get(key []byte) ([]byte, bool) {
	if v.closed.Load() || v.pool.closed.Load() {
		return nil, false
	}
	s := v.pool.valueShardForBytes(v.dbID, key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if v.closed.Load() || v.pool.closed.Load() {
		return nil, false
	}
	if m := s.byDB[v.dbID]; m != nil {
		if e, ok := m[string(key)]; ok {
			s.moveToFront(e)
			addSat(&s.hits)
			return e.value, true
		}
	}
	addSat(&s.misses)
	return nil, false
}

func (v *PoolValueSpace) Peek(key []byte) ([]byte, bool) {
	if v.closed.Load() || v.pool.closed.Load() {
		return nil, false
	}
	s := v.pool.valueShardForBytes(v.dbID, key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if v.closed.Load() || v.pool.closed.Load() {
		return nil, false
	}
	if m := s.byDB[v.dbID]; m != nil {
		if e, ok := m[string(key)]; ok {
			return e.value, true
		}
	}
	return nil, false
}

// RecordBatchLookups records distinct batch value hits and misses admitted by a DB.
func (v *PoolValueSpace) RecordBatchLookups(hits, misses int) {
	if v == nil || v.closed.Load() || v.pool.closed.Load() {
		return
	}
	if hits > 0 {
		v.pool.batchHits.Add(uint64(hits))
	}
	if misses > 0 {
		v.pool.batchMisses.Add(uint64(misses))
	}
}

func (v *PoolValueSpace) Put(key string, value []byte) {
	if v.closed.Load() || v.pool.closed.Load() {
		return
	}
	representable := entrysize.Representable(uint64(len(key)), uint64(len(value)))
	var uCharge uint64
	if representable {
		uCharge = entrysize.CacheCharge(uint64(len(key)), uint64(len(value)))
	}
	s := v.pool.valueShardForString(v.dbID, key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if v.closed.Load() || v.pool.closed.Load() {
		return
	}
	capBytes := s.limit
	if v.pool.maxEntry > 0 && v.pool.maxEntry < capBytes {
		capBytes = v.pool.maxEntry
	}
	if !representable || capBytes <= 0 || uCharge > uint64(capBytes) {
		s.deleteLocked(v.dbID, key)
		return
	}
	charge := int64(uCharge)
	m := s.byDB[v.dbID]
	if m != nil {
		if e, ok := m[key]; ok {
			delta := charge - e.charge
			s.used += delta
			v.bytes.Add(delta)
			delete(m, key)
			e.key = key
			e.value = value
			e.charge = charge
			m[key] = e
			s.moveToFront(e)
			for s.used > s.limit {
				s.evictTail()
			}
			return
		}
	} else {
		m = make(map[string]*poolValueEntry)
		s.byDB[v.dbID] = m
	}
	e := &poolValueEntry{
		owner:  v,
		dbID:   v.dbID,
		key:    key,
		value:  value,
		charge: charge,
	}
	m[key] = e
	s.pushFront(e)
	s.used += charge
	s.entries++
	v.bytes.Add(charge)
	for s.used > s.limit {
		s.evictTail()
	}
}

func (v *PoolValueSpace) Delete(key string) {
	if v.closed.Load() || v.pool.closed.Load() {
		return
	}
	s := v.pool.valueShardForString(v.dbID, key)
	s.mu.Lock()
	s.deleteLocked(v.dbID, key)
	s.mu.Unlock()
}

func (v *PoolValueSpace) Clear() {
	if v == nil {
		return
	}
	for i := range v.pool.valueShards {
		s := &v.pool.valueShards[i]
		s.mu.Lock()
		s.purgeDBLocked(v.dbID)
		s.mu.Unlock()
	}
}

func (v *PoolValueSpace) Close() {
	if v == nil || !v.closed.CompareAndSwap(false, true) {
		return
	}
	v.Clear()
	v.pool.activeDBs.Add(^uint64(0))
}

func (v *PoolValueSpace) Bytes() int64 {
	if v == nil {
		return 0
	}
	return max(0, v.bytes.Load())
}

func (v *PoolValueSpace) Evictions() uint64 {
	if v == nil {
		return 0
	}
	return v.evictions.Load()
}

type poolValueEntry struct {
	owner      *PoolValueSpace
	dbID       uint64
	key        string
	value      []byte
	charge     int64
	prev, next *poolValueEntry
}

type valueShard struct {
	mu         sync.Mutex
	limit      int64
	used       int64
	entries    uint64
	hits       uint64
	misses     uint64
	evictions  uint64
	byDB       map[uint64]map[string]*poolValueEntry
	head, tail *poolValueEntry
}

func (s *valueShard) deleteLocked(dbID uint64, key string) {
	m := s.byDB[dbID]
	if m == nil {
		return
	}
	e, ok := m[key]
	if !ok {
		return
	}
	s.unlink(e)
	delete(m, key)
	if len(m) == 0 {
		delete(s.byDB, dbID)
	}
	s.used -= e.charge
	s.entries--
	e.owner.bytes.Add(-e.charge)
}

func (s *valueShard) purgeDBLocked(dbID uint64) {
	m := s.byDB[dbID]
	if len(m) == 0 {
		delete(s.byDB, dbID)
		return
	}
	var reclaimed int64
	var owner *PoolValueSpace
	for _, e := range m {
		owner = e.owner
		s.unlink(e)
		reclaimed += e.charge
		s.entries--
	}
	delete(s.byDB, dbID)
	s.used -= reclaimed
	if owner != nil {
		owner.bytes.Add(-reclaimed)
	}
}

func (s *valueShard) evictTail() {
	e := s.tail
	s.unlink(e)
	if m := s.byDB[e.dbID]; m != nil {
		delete(m, e.key)
		if len(m) == 0 {
			delete(s.byDB, e.dbID)
		}
	}
	s.used -= e.charge
	s.entries--
	addSat(&s.evictions)
	e.owner.bytes.Add(-e.charge)
	addAtomicSat(&e.owner.evictions)
}

func (s *valueShard) pushFront(e *poolValueEntry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	} else {
		s.tail = e
	}
	s.head = e
}

func (s *valueShard) moveToFront(e *poolValueEntry) {
	if s.head == e {
		return
	}
	s.unlink(e)
	s.pushFront(e)
}

func (s *valueShard) unlink(e *poolValueEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

// PoolPageSpace scopes one foreground B+tree pager's clean immutable pages inside a Pool.
type PoolPageSpace struct {
	pool    *Pool
	spaceID uint64
	bytes   atomic.Int64
	closed  atomic.Bool
}

func (ps *PoolPageSpace) Get(pageID uint64) (*[PageBytes]byte, bool) {
	if ps == nil || ps.closed.Load() || ps.pool.closed.Load() {
		return nil, false
	}
	s := ps.pool.pageShardFor(ps.spaceID, pageID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if ps.closed.Load() || ps.pool.closed.Load() {
		return nil, false
	}
	if m := s.byDB[ps.spaceID]; m != nil {
		if e, ok := m[pageID]; ok {
			s.moveToFront(e)
			addSat(&s.hits)
			return e.page, true
		}
	}
	addSat(&s.misses)
	return nil, false
}

func (ps *PoolPageSpace) Put(pageID uint64, page *[PageBytes]byte) {
	if ps == nil || page == nil || ps.closed.Load() || ps.pool.closed.Load() {
		return
	}
	s := ps.pool.pageShardFor(ps.spaceID, pageID)
	s.mu.Lock()
	defer s.mu.Unlock()
	if ps.closed.Load() || ps.pool.closed.Load() {
		return
	}
	if s.limit < PageCharge {
		s.deleteLocked(ps.spaceID, pageID)
		return
	}
	m := s.byDB[ps.spaceID]
	if m != nil {
		if e, ok := m[pageID]; ok {
			e.page = page
			s.moveToFront(e)
			return
		}
	} else {
		m = make(map[uint64]*poolPageEntry)
		s.byDB[ps.spaceID] = m
	}
	e := &poolPageEntry{
		owner:   ps,
		spaceID: ps.spaceID,
		pageID:  pageID,
		page:    page,
	}
	m[pageID] = e
	s.pushFront(e)
	s.used += PageCharge
	s.entries++
	ps.bytes.Add(PageCharge)
	for s.used > s.limit {
		s.evictTail()
	}
}

func (ps *PoolPageSpace) Delete(pageID uint64) {
	if ps == nil || ps.closed.Load() || ps.pool.closed.Load() {
		return
	}
	s := ps.pool.pageShardFor(ps.spaceID, pageID)
	s.mu.Lock()
	s.deleteLocked(ps.spaceID, pageID)
	s.mu.Unlock()
}

func (ps *PoolPageSpace) Clear() {
	if ps == nil {
		return
	}
	for i := range ps.pool.pageShards {
		s := &ps.pool.pageShards[i]
		s.mu.Lock()
		s.purgeSpaceLocked(ps.spaceID)
		s.mu.Unlock()
	}
}

func (ps *PoolPageSpace) Close() {
	if ps == nil || !ps.closed.CompareAndSwap(false, true) {
		return
	}
	ps.Clear()
}

func (ps *PoolPageSpace) Bytes() int64 {
	if ps == nil {
		return 0
	}
	return max(0, ps.bytes.Load())
}

type poolPageEntry struct {
	owner      *PoolPageSpace
	spaceID    uint64
	pageID     uint64
	page       *[PageBytes]byte
	prev, next *poolPageEntry
}

type pageShard struct {
	mu         sync.Mutex
	limit      int64
	used       int64
	entries    uint64
	hits       uint64
	misses     uint64
	evictions  uint64
	byDB       map[uint64]map[uint64]*poolPageEntry
	head, tail *poolPageEntry
}

func (s *pageShard) deleteLocked(spaceID, pageID uint64) {
	m := s.byDB[spaceID]
	if m == nil {
		return
	}
	e, ok := m[pageID]
	if !ok {
		return
	}
	s.unlink(e)
	delete(m, pageID)
	if len(m) == 0 {
		delete(s.byDB, spaceID)
	}
	s.used -= PageCharge
	s.entries--
	e.owner.bytes.Add(-PageCharge)
}

func (s *pageShard) purgeSpaceLocked(spaceID uint64) {
	m := s.byDB[spaceID]
	if len(m) == 0 {
		delete(s.byDB, spaceID)
		return
	}
	var reclaimed int64
	var owner *PoolPageSpace
	for _, e := range m {
		owner = e.owner
		s.unlink(e)
		reclaimed += PageCharge
		s.entries--
	}
	delete(s.byDB, spaceID)
	s.used -= reclaimed
	if owner != nil {
		owner.bytes.Add(-reclaimed)
	}
}

func (s *pageShard) evictTail() {
	e := s.tail
	s.unlink(e)
	if m := s.byDB[e.spaceID]; m != nil {
		delete(m, e.pageID)
		if len(m) == 0 {
			delete(s.byDB, e.spaceID)
		}
	}
	s.used -= PageCharge
	s.entries--
	addSat(&s.evictions)
	e.owner.bytes.Add(-PageCharge)
}

func (s *pageShard) pushFront(e *poolPageEntry) {
	e.prev = nil
	e.next = s.head
	if s.head != nil {
		s.head.prev = e
	} else {
		s.tail = e
	}
	s.head = e
}

func (s *pageShard) moveToFront(e *poolPageEntry) {
	if s.head == e {
		return
	}
	s.unlink(e)
	s.pushFront(e)
}

func (s *pageShard) unlink(e *poolPageEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		s.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		s.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

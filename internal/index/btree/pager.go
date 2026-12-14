package btree

import (
	"container/list"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anaregdesign/tarp/internal/cache"
	"github.com/anaregdesign/tarp/internal/index"
	"github.com/anaregdesign/tarp/internal/platform"
)

const MinBudget int64 = 256 << 10
const DefaultBudget int64 = 8 << 20
const pageCharge = pageSize + 192

const (
	_ uint = pageSize - cache.PageBytes
	_ uint = cache.PageBytes - pageSize
	_ uint = pageCharge - cache.PageCharge
	_ uint = cache.PageCharge - pageCharge
)

// countedFile measures logical file lengths (including holes), rather than
// inferring host-device writes from a scratch file's apparent size.
type countedFile struct {
	*os.File
	size        int64
	total, peak *atomic.Int64
}

func (f *countedFile) resize(size int64) {
	if size == f.size {
		return
	}
	total := f.total.Add(size - f.size)
	f.size = size
	for peak := f.peak.Load(); total > peak; peak = f.peak.Load() {
		if f.peak.CompareAndSwap(peak, total) {
			break
		}
	}
}
func (f *countedFile) Write(b []byte) (int, error) {
	n, err := f.File.Write(b)
	f.resize(f.size + int64(n))
	return n, err
}
func (f *countedFile) WriteAt(b []byte, off int64) (int, error) {
	n, err := f.File.WriteAt(b, off)
	if n > 0 && off+int64(n) > f.size {
		f.resize(off + int64(n))
	}
	return n, err
}
func (f *countedFile) Truncate(size int64) error {
	if err := f.File.Truncate(size); err != nil {
		return err
	}
	f.resize(size)
	return nil
}
func (f *countedFile) Close() error { err := f.File.Close(); f.resize(0); return err }
func (s *pager) temp() (*countedFile, error) {
	file, err := platform.OpenScratch(s.dir, "tarp-index-*")
	if err != nil {
		return nil, err
	}
	return &countedFile{File: file, total: &s.scratchBytes, peak: &s.scratchPeak}, nil
}

type cachedPage struct {
	id    uint64
	p     *page
	owner uint64
}
type pageFile interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
}

type pager struct {
	budget                    int64
	scratchBytes, scratchPeak atomic.Int64
	mu                        sync.Mutex
	file                      pageFile
	base                      io.ReaderAt
	baseCloser                io.Closer
	basePages                 uint64
	dir                       string
	pool                      *cache.PoolPageSpace
	capacity                  int
	cache                     map[uint64]*list.Element
	branches, ordinary        list.List
	overflows                 list.List
	root, maxKey              atomic.Uint64
	top                       uint64
	stats                     index.Metrics

	// The writer alone owns the allocator. Freed page numbers use a bounded
	// stack in memory with a private file for older free entries.
	free      [128]uint64
	freeN     int
	freeFile  *countedFile
	freeBytes int64
}

func newPager(dir string, budget int64) (*pager, error) {
	if budget == 0 {
		budget = DefaultBudget
	}
	if budget < MinBudget {
		return nil, fmt.Errorf("btree: index budget %d below %d", budget, MinBudget)
	}
	// Reserve half for descent/encoding, rollback and scratch buffers.
	s := &pager{budget: budget, dir: dir, capacity: int(budget / 2 / pageCharge), cache: make(map[uint64]*list.Element)}
	f, err := s.temp()
	if err != nil {
		return nil, err
	}
	s.file = f
	return s, nil
}
func (s *pager) queue(p *page) *list.List {
	switch p[4] {
	case branch:
		return &s.branches
	case overflow:
		return &s.overflows
	default:
		return &s.ordinary
	}
}

// Dirty pages are the byte-bounded write buffer. Pinned root generations can
// spill to disk without changing their page IDs or retaining extra heap.
func (s *pager) cachePage(id uint64, p *page, owner uint64) error {
	if item := s.cache[id]; item != nil {
		e := item.Value.(cachedPage)
		s.queue(e.p).Remove(item)
		delete(s.cache, id)
	}
	for len(s.cache) >= s.capacity {
		// Streaming key payloads must not evict validated tree nodes.
		item := s.overflows.Back()
		if item == nil {
			item = s.ordinary.Back()
		}
		if item == nil {
			item = s.branches.Back()
		}
		entry := item.Value.(cachedPage)
		if entry.id == s.root.Load() {
			other := item.Prev()
			if other == nil {
				other = s.branches.Back()
				if other == item {
					other = s.ordinary.Back()
				}
			}
			if other != nil {
				item = other
				entry = item.Value.(cachedPage)
			}
		}
		if entry.owner != 0 {
			if err := s.flush(entry.id, entry.p); err != nil {
				return err
			}
		}
		delete(s.cache, entry.id)
		s.queue(entry.p).Remove(item)
		s.stats.Evictions++
		if s.pool != nil {
			s.pool.Put(entry.id, (*[cache.PageBytes]byte)(entry.p))
		}
	}
	s.cache[id] = s.queue(p).PushFront(cachedPage{id: id, p: p, owner: owner})
	s.stats.CachePeakBytes = max(s.stats.CachePeakBytes, uint64(len(s.cache))*pageCharge)
	return nil
}
func (s *pager) flush(id uint64, p *page) error {
	if id <= s.basePages {
		return errPage
	}
	start := time.Now()
	n, err := s.file.WriteAt(p[:], int64(id-s.basePages-1)*pageSize)
	s.stats.SpillNanoseconds += uint64(time.Since(start))
	if err != nil {
		return err
	}
	if n != pageSize {
		return io.ErrShortWrite
	}
	s.stats.SpillWrites++
	return nil
}
func (s *pager) read(id uint64) (*page, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readLocked(id, false)
}

func (s *pager) readLocked(id uint64, wantOverflow bool) (*page, error) {
	if s.file == nil {
		return nil, os.ErrClosed
	}
	if id == 0 || id > s.top {
		return nil, errPage
	}
	if item := s.cache[id]; item != nil {
		p := item.Value.(cachedPage).p
		if wantOverflow && p[4] != overflow {
			return nil, errPage
		}
		s.queue(p).MoveToFront(item)
		return p, nil
	}
	if s.pool != nil {
		if raw, ok := s.pool.Get(id); ok {
			p := (*page)(raw)
			if wantOverflow && p[4] != overflow {
				return nil, errPage
			}
			return p, nil
		}
	}
	p := new(page)
	var source io.ReaderAt
	var offset int64
	if id <= s.basePages {
		source, offset = s.base, int64(id-1)*pageSize
	} else {
		source, offset = s.file, int64(id-s.basePages-1)*pageSize
	}
	if _, err := source.ReadAt(p[:], offset); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, errors.Join(errPage, err)
		}
		return nil, err
	}
	if err := p.check(id); err != nil {
		return nil, err
	}
	if wantOverflow && p[4] != overflow {
		return nil, errPage
	}
	if p[4] != overflow {
		// A derived index cannot contain a key longer than any key this
		// process has inserted. Guard both address and length before following
		// an overflow pointer from a page read off disk.
		for i := 0; i < p.count(); i++ {
			c, _ := p.raw(i)
			if c.length > s.maxKey.Load() || c.tail > s.top || c.child > s.top {
				return nil, errPage
			}
		}
	}
	if p.link() > s.top {
		return nil, errPage
	}
	if err := p.validateOrder(func(child uint64) (*page, error) { return s.readLocked(child, true) }); err != nil {
		return nil, err
	}
	s.stats.PageReads++
	switch p[4] {
	case branch:
		s.stats.BranchReads++
	case leaf:
		s.stats.LeafReads++
	case overflow:
		s.stats.OverflowReads++
	}
	if s.pool != nil {
		s.pool.Put(id, (*[cache.PageBytes]byte)(p))
		return p, nil
	}
	if err := s.cachePage(id, p, 0); err != nil {
		return nil, err
	}
	return p, nil
}

// A page created in this transaction can be updated in place until a
// reader-visible root is published. A B+tree page-cache miss falls back to copy-on-write.
func (s *pager) private(id, owner uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.cache[id]
	return e != nil && e.Value.(cachedPage).owner == owner
}
func (s *pager) write(id uint64, p *page, owner uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return os.ErrClosed
	}
	if s.pool != nil {
		s.pool.Delete(id)
	}
	return s.cachePage(id, p, owner)
}
func (s *pager) allocate() (uint64, error) {
	if s.freeN == 0 && s.freeBytes > 0 {
		var b [128 * 8]byte
		n := min(int64(len(b)), s.freeBytes)
		if _, err := s.freeFile.ReadAt(b[:n], s.freeBytes-n); err != nil {
			return 0, err
		}
		s.freeBytes -= n
		s.freeN = int(n) / 8
		for i := range s.freeN {
			s.free[i] = order.Uint64(b[i*8:])
		}
	}
	if s.freeN > 0 {
		s.freeN--
		return s.free[s.freeN], nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.top >= math.MaxInt64/pageSize {
		return 0, errors.New("btree: page ID exhausted")
	}
	s.top++
	return s.top, nil
}
func (s *pager) release(id uint64) error {
	// A runtime root may stop referencing a page from the durable image.
	// That page ID remains reserved for readers and cannot enter the allocator.
	if id <= s.basePages {
		return nil
	}
	s.mu.Lock()
	if e := s.cache[id]; e != nil {
		s.queue(e.Value.(cachedPage).p).Remove(e)
		delete(s.cache, id)
	}
	if s.pool != nil {
		s.pool.Delete(id)
	}
	s.mu.Unlock()

	if s.freeN == len(s.free) {
		if s.freeFile == nil {
			f, err := s.temp()
			if err != nil {
				return err
			}
			s.freeFile = f
		}
		var b [128 * 8]byte
		for i, v := range s.free {
			order.PutUint64(b[i*8:], v)
		}
		if _, err := s.freeFile.WriteAt(b[:], s.freeBytes); err != nil {
			return err
		}
		s.freeBytes += int64(len(b))
		s.freeN = 0
	}
	s.free[s.freeN] = id
	s.freeN++
	return nil
}
func (s *pager) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var err error
	if s.file != nil {
		err = s.file.Close()
		s.file = nil
	}
	if s.baseCloser != nil {
		err = errors.Join(err, s.baseCloser.Close())
		s.base, s.baseCloser = nil, nil
	}
	if s.freeFile != nil {
		err = errors.Join(err, s.freeFile.Close())
		s.freeFile = nil
	}
	if s.pool != nil {
		s.pool.Close()
	}
	s.cache = nil
	s.branches.Init()
	s.ordinary.Init()
	s.overflows.Init()
	return err
}

func (s *pager) dropCleanLocalLocked() {
	clear(s.cache)
	s.branches.Init()
	s.ordinary.Init()
	s.overflows.Init()
}
func (s *pager) metrics() index.Metrics {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.stats
	m.CacheBytes = uint64(len(s.cache)) * pageCharge
	m.ScratchBytes = uint64(s.scratchBytes.Load())
	m.ScratchPeakBytes = uint64(s.scratchPeak.Load())
	return m
}

// idLog bounds rollback/retirement bookkeeping even for large batches.
type idLog struct {
	buf   [128]uint64
	n     int
	file  *countedFile
	bytes int64
}

func (l *idLog) add(s *pager, id uint64) error {
	if l.n == len(l.buf) {
		if l.file == nil {
			f, err := s.temp()
			if err != nil {
				return err
			}
			l.file = f
		}
		var b [128 * 8]byte
		for i, v := range l.buf {
			order.PutUint64(b[i*8:], v)
		}
		if _, err := l.file.WriteAt(b[:], l.bytes); err != nil {
			return err
		}
		l.bytes += int64(len(b))
		l.n = 0
	}
	l.buf[l.n] = id
	l.n++
	return nil
}
func (l *idLog) each(visit func(uint64) error) error {
	var b [128 * 8]byte
	for pos := int64(0); pos < l.bytes; pos += int64(len(b)) {
		if _, err := l.file.ReadAt(b[:], pos); err != nil {
			return err
		}
		for i := range len(b) / 8 {
			if err := visit(order.Uint64(b[i*8:])); err != nil {
				return err
			}
		}
	}
	for _, v := range l.buf[:l.n] {
		if err := visit(v); err != nil {
			return err
		}
	}
	return nil
}
func (l *idLog) close() error {
	if l.file != nil {
		return l.file.Close()
	}
	return nil
}

// A retired page stays in a spillable FIFO until no pinned root can see
// it. Recycle entire linked chunks in the scratch file. Moving the remaining
// suffix would make a foreground writer pay for every overlapping snapshot.
const (
	retirementBudget  = 256
	retirementChunk   = 16 << 10
	retirementPayload = retirementChunk - 16 // last slot links the next chunk
)

type retireQueue struct {
	file       *countedFile
	start, end int64
	free       int64 // one-based offset of the first reusable chunk, zero if none
	count      uint64
}

func (q *retireQueue) link(offset, next int64) error {
	var buf [8]byte
	order.PutUint64(buf[:], uint64(next))
	_, err := q.file.WriteAt(buf[:], offset+retirementPayload)
	return err
}

func (q *retireQueue) next(offset int64) (int64, error) {
	var buf [8]byte
	if _, err := q.file.ReadAt(buf[:], offset+retirementPayload); err != nil {
		return 0, err
	}
	link := int64(order.Uint64(buf[:]))
	if link != 0 && (link < 1 || link > q.file.size || (link-1)%retirementChunk != 0 || link == offset+1) {
		return 0, errPage
	}
	return link, nil
}

func (q *retireQueue) enqueue(b []byte) error {
	for len(b) > 0 {
		available := retirementPayload - q.end%retirementChunk
		if available == 0 {
			var next int64
			if q.free != 0 {
				next = q.free - 1
				var err error
				q.free, err = q.next(next)
				if err != nil {
					return err
				}
			} else {
				// A previously recycled tail can end below the high-water mark.
				if q.file.size > math.MaxInt64-retirementChunk {
					return errPage
				}
				next = (q.file.size + retirementChunk - 1) / retirementChunk * retirementChunk
			}
			if err := q.link(q.end-retirementPayload, next+1); err != nil {
				return err
			}
			q.end = next
			available = retirementPayload
		}
		n := min(int64(len(b)), available)
		if _, err := q.file.WriteAt(b[:n], q.end); err != nil {
			return err
		}
		q.end += n
		q.count += uint64(n / 16)
		b = b[n:]
	}
	return nil
}

func (q *retireQueue) append(s *pager, rootGeneration uint64, l *idLog) error {
	if l.n == 0 && l.bytes == 0 {
		return nil
	}
	if q.file == nil {
		f, err := s.temp()
		if err != nil {
			return err
		}
		q.file = f
	}
	var buf [2048]byte
	used := 0
	flush := func() error {
		if used == 0 {
			return nil
		}
		if err := q.enqueue(buf[:used]); err != nil {
			return err
		}
		used = 0
		return nil
	}
	err := l.each(func(id uint64) error {
		order.PutUint64(buf[used:], rootGeneration)
		order.PutUint64(buf[used+8:], id)
		used += 16
		if used == len(buf) {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

// collect charges each retired page once. Neither the number of older roots
// released together nor the number of still-pinned pages increases the cap.
func (q *retireQueue) collect(s *pager, oldestRootGeneration uint64) error {
	var buf [2048]byte
	remaining := retirementBudget
	for remaining > 0 && q.count != 0 {
		available := retirementPayload - q.start%retirementChunk
		if available == 0 {
			head := q.start - retirementPayload
			next, err := q.next(head)
			if err != nil {
				return err
			}
			if next == 0 {
				return errPage
			}
			if err := q.link(head, q.free); err != nil {
				return err
			}
			q.free = head + 1
			q.start = next - 1
			available = retirementPayload
		}
		n := min(int64(len(buf)), available, int64(remaining)*16, int64(q.count)*16)
		if _, err := q.file.ReadAt(buf[:n], q.start); err != nil {
			return err
		}
		for i := 0; i < int(n); i += 16 {
			if order.Uint64(buf[i:]) >= oldestRootGeneration {
				return nil
			}
			if err := s.release(order.Uint64(buf[i+8:])); err != nil {
				return err
			}
			q.start += 16
			q.count--
			remaining--
		}
		if q.count == 0 {
			q.start, q.end, q.free = 0, 0, 0
			return q.file.Truncate(0)
		}
	}
	return nil
}

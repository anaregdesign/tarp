package btree

import (
	"errors"
	"math"
	"os"
	"sync"
	"sync/atomic"

	"github.com/anaregdesign/tarp/internal/cache"
	"github.com/anaregdesign/tarp/internal/index"
)

type tree struct {
	p                    *pager
	writer               sync.Mutex
	mu                   sync.Mutex
	root, rootGeneration uint64
	count                int
	oldest, newest       *rootPin
	pinnedGenerations    uint64
	sweeping             bool
	activeViews          uint64
	retiredPages         atomic.Uint64
	closed               bool
	stopped              chan struct{}
	reads                readWorkspace
	pending              *transaction
	packed               packedHeader // dense bulk-built image, protected by writer
	retired              retireQueue
	allocErr             error
}

// NewIn puts all disk workspace for the derived index on the chosen filesystem.
func NewIn(dir string, budget int64) (index.Backend, error) {
	return newTree(dir, budget, nil)
}

// NewInWithPool attaches a shared clean-page pool while keeping dirty pages and
// scratch spill strictly DB-local.
func NewInWithPool(dir string, budget int64, pool *cache.PoolPageSpace) (index.Backend, error) {
	return newTree(dir, budget, pool)
}

func newTree(dir string, budget int64, pool *cache.PoolPageSpace) (index.Backend, error) {
	p, err := newPager(dir, budget)
	if err != nil {
		if pool != nil {
			pool.Close()
		}
		return nil, err
	}
	p.pool = pool
	return &tree{p: p, rootGeneration: 1, stopped: make(chan struct{}), reads: newReadWorkspace(p.budget)}, nil
}

func (t *tree) PurgeCleanPages() {
	if t.p.pool != nil {
		t.p.pool.Clear()
	}
}
func (t *tree) Metrics() index.Metrics {
	m := t.p.metrics()
	t.mu.Lock()
	m.ActiveViews = t.activeViews
	m.PinnedRootGenerations = t.pinnedGenerations
	t.mu.Unlock()
	m.RetiredPages = t.retiredPages.Load()
	t.reads.metrics(&m)
	return m
}
func (t *tree) Count() int { t.mu.Lock(); defer t.mu.Unlock(); return t.count }
func (t *tree) View() index.View {
	t.mu.Lock()
	defer t.mu.Unlock()
	v := &view{tree: t, root: t.root, rootGeneration: t.rootGeneration}
	if t.closed {
		v.rootGeneration = 0
	} else {
		if t.newest == nil || t.newest.generation != v.rootGeneration {
			v.owned = rootPin{generation: v.rootGeneration, prev: t.newest}
			if t.newest == nil {
				t.oldest = &v.owned
			} else {
				t.newest.next = &v.owned
			}
			t.newest = &v.owned
			t.pinnedGenerations++
		}
		v.pin = t.newest
		v.pin.refs++
		t.activeViews++
	}
	return v
}
func (t *tree) Lookup(key string) (index.Address, bool, error) {
	v := t.View()
	defer v.Close()
	return v.Lookup(key)
}
func (t *tree) Begin() index.Tx {
	t.writer.Lock()
	t.mu.Lock()
	root, count, rootGeneration := t.root, t.count, t.rootGeneration
	oldestRootGeneration := t.oldestGeneration()
	closed := t.closed
	t.mu.Unlock()
	var err error
	if closed {
		err = os.ErrClosed
	} else if rootGeneration == math.MaxUint64 {
		err = errors.New("btree: root generation exhausted")
	} else if t.allocErr != nil {
		err = t.allocErr
	} else {
		err = t.reclaim(oldestRootGeneration)
		if err != nil {
			t.allocErr = err
		}
	}
	return &transaction{tree: t, root: root, count: count, rootGeneration: rootGeneration, err: err}
}
func (t *tree) reclaim(oldestRootGeneration uint64) error {
	err := t.retired.collect(t.p, oldestRootGeneration)
	if prev := t.pending; prev != nil {
		if err == nil {
			if prev.rootGeneration < oldestRootGeneration {
				err = prev.old.each(t.p.release)
			} else {
				err = t.retired.append(t.p, prev.rootGeneration, &prev.old)
			}
		}
		err = errors.Join(err, prev.old.close(), prev.allocated.close())
		t.pending = nil
	}
	t.retiredPages.Store(t.retired.count)
	return err
}
func (t *tree) Close() error {
	t.writer.Lock()
	defer t.writer.Unlock()
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		close(t.stopped)
	}
	t.mu.Unlock()
	var err error
	if prev := t.pending; prev != nil {
		err = errors.Join(prev.allocated.close(), prev.old.close())
		t.pending = nil
	}
	if f := t.retired.file; f != nil {
		err = errors.Join(err, f.Close())
		t.retired.file = nil
	}
	t.retiredPages.Store(0)
	return errors.Join(err, t.p.close())
}

// Roots are published monotonically. A view pins the newest generation and
// an arbitrary close unlinks exactly one node. Begin reads the oldest in O(1).
type rootPin struct {
	generation, refs uint64
	prev, next       *rootPin
}

func (t *tree) oldestGeneration() uint64 {
	if t.oldest == nil {
		return t.rootGeneration
	}
	return t.oldest.generation
}

type view struct {
	pin                  *rootPin
	owned                rootPin
	tree                 *tree
	root, rootGeneration uint64
}

func (v *view) Close() {
	t := v.tree
	t.mu.Lock()
	defer t.mu.Unlock()
	if v.rootGeneration != 0 {
		v.rootGeneration = 0
		t.activeViews--
		p := v.pin
		v.pin = nil
		p.refs--
		if p.refs != 0 {
			return
		}
		oldest := p == t.oldest
		if p.prev == nil {
			t.oldest = p.next
		} else {
			p.prev.next = p.next
		}
		if p.next == nil {
			t.newest = p.prev
		} else {
			p.next.prev = p.prev
		}
		p.prev, p.next = nil, nil
		t.pinnedGenerations--
		if oldest && !t.closed && !t.sweeping && t.retiredPages.Load() > retirementBudget {
			t.sweeping = true
			go t.sweepRetired()
		}
	}
}

// Spill reclamation can continue even after the last writer exits. Drop the
// writer lock after each bounded slice. Close takes that same lock before
// closing the scratch files.
func (t *tree) sweepRetired() {
	for {
		t.writer.Lock()
		t.mu.Lock()
		oldest := t.oldestGeneration()
		if t.closed || t.allocErr != nil || t.retired.count == 0 {
			t.sweeping = false
			t.mu.Unlock()
			t.writer.Unlock()
			return
		}
		t.mu.Unlock()
		before := t.retired.count
		t.allocErr = t.retired.collect(t.p, oldest)
		t.retiredPages.Add(^(before - t.retired.count) + 1)
		t.mu.Lock()
		stop := t.retired.count == before && t.oldestGeneration() == oldest
		if stop {
			t.sweeping = false
		}
		t.mu.Unlock()
		t.writer.Unlock()
		if stop {
			return
		}
	}
}

func (v *view) valid() bool {
	v.tree.mu.Lock()
	defer v.tree.mu.Unlock()
	return v.rootGeneration != 0 && !v.tree.closed
}
func (v *view) Lookup(key string) (index.Address, bool, error) {
	if err := v.beginRead(); err != nil {
		return index.Address{}, false, err
	}
	defer v.tree.reads.release()
	return lookup(v.tree.p, v.root, key)
}
func lookup(s *pager, id uint64, key string) (index.Address, bool, error) {
	for depth := 0; id != 0 && depth < maxDepth; depth++ {
		p, err := s.read(id)
		if err != nil {
			return index.Address{}, false, err
		}
		i, found, err := p.search(s, key)
		if err != nil {
			return index.Address{}, false, err
		}
		if p[4] == leaf {
			if !found {
				return index.Address{}, false, nil
			}
			c, err := p.raw(i)
			return c.address, err == nil, err
		}
		id = p.child(i)
	}
	if id != 0 {
		return index.Address{}, false, errPage
	}
	return index.Address{}, false, nil
}

// LookupMany shares one immutable root across the requested keys.
func (t *tree) LookupMany(keys []string, set func(int, index.Address, bool)) error {
	v := t.View().(*view)
	defer v.Close()
	return v.LookupMany(keys, set)
}

package engine

import (
	"errors"
	"fmt"

	"github.com/anaregdesign/tarp/internal/cache"
)

// CachePoolOptions configures a node-shared clean cache pool across multiple DBs.
type CachePoolOptions = cache.PoolOptions

// CachePoolMetrics reports a point-in-time snapshot of a CachePool.
type CachePoolMetrics = cache.PoolMetrics

// CachePool shares immutable clean value-cache entries and flushed, read-only
// B+tree index pages across multiple DB instances on a process or node.
// Dirty B+tree pages, page allocation, and write-back scratch stay strictly DB-local.
type CachePool struct {
	pool *cache.Pool
}

// NewCachePool creates a sharded clean cache pool.
func NewCachePool(opts CachePoolOptions) (*CachePool, error) {
	p, err := cache.NewPool(opts)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidOptions, err)
	}
	return &CachePool{pool: p}, nil
}

// Metrics returns an aggregated snapshot across all pool shards.
func (p *CachePool) Metrics() CachePoolMetrics {
	if p == nil || p.pool == nil {
		return CachePoolMetrics{}
	}
	return p.pool.Metrics()
}

// Close marks the pool closed and immediately purges all cached values and pages.
func (p *CachePool) Close() {
	if p != nil && p.pool != nil {
		p.pool.Close()
	}
}

func (p *CachePool) openValueSpace() (*cache.PoolValueSpace, error) {
	space, err := p.pool.OpenValueSpace()
	if errors.Is(err, cache.ErrPoolClosed) {
		return nil, ErrClosed
	}
	return space, err
}

func (p *CachePool) openPageSpace() (*cache.PoolPageSpace, error) {
	if p == nil {
		return nil, nil
	}
	space, err := p.pool.OpenPageSpace()
	if errors.Is(err, cache.ErrPoolClosed) {
		return nil, ErrClosed
	}
	return space, err
}

// valueCache avoids interface dispatch and slice argument escape on hot Get/BatchGet paths.
type valueCache struct {
	local  *cache.Cache
	shared *cache.PoolValueSpace
}

func (c valueCache) valid() bool {
	return c.local != nil || c.shared != nil
}

func (c valueCache) Get(key []byte) ([]byte, bool) {
	if c.shared != nil {
		return c.shared.Get(key)
	}
	return c.local.Get(key)
}

func (c valueCache) Peek(key []byte) ([]byte, bool) {
	if c.shared != nil {
		return c.shared.Peek(key)
	}
	return c.local.Peek(key)
}

func (c valueCache) RecordBatchLookups(hits, misses int) {
	if c.shared != nil {
		c.shared.RecordBatchLookups(hits, misses)
	}
}

func (c valueCache) Put(key string, value []byte) {
	if c.shared != nil {
		c.shared.Put(key, value)
		return
	}
	c.local.Put(key, value)
}

func (c valueCache) Delete(key string) {
	if c.shared != nil {
		c.shared.Delete(key)
		return
	}
	c.local.Delete(key)
}

func (c valueCache) Clear() {
	if c.shared != nil {
		c.shared.Clear()
		return
	}
	c.local.Clear()
}

func (c valueCache) Close() {
	if c.shared != nil {
		c.shared.Close()
		return
	}
	if c.local != nil {
		c.local.Close()
	}
}

func (c valueCache) Bytes() int64 {
	if c.shared != nil {
		return c.shared.Bytes()
	}
	return c.local.Bytes()
}

func (c valueCache) Evictions() uint64 {
	if c.shared != nil {
		return c.shared.Evictions()
	}
	return c.local.Evictions()
}

func (c valueCache) LimitBytes(opts Options) uint64 {
	if opts.CachePool != nil && opts.CachePool.pool != nil {
		return uint64(opts.CachePool.pool.ValueBudgetBytes())
	}
	return uint64(opts.ValueCacheBudgetBytes)
}

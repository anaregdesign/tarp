package tarp

import "github.com/anaregdesign/tarp/internal/engine"

// CachePoolOptions configures a node-shared clean cache pool across multiple DBs.
//
// Either set TotalBudgetBytes alone (which splits 75% to clean values and 25%
// to clean B+tree pages when both sub-budgets are zero) or configure
// ValueBudgetBytes and PageBudgetBytes explicitly. Zero across all three
// budgets selects a 256 MiB pool split 75% / 25%.
type CachePoolOptions = engine.CachePoolOptions

// CachePoolMetrics reports a point-in-time snapshot of a [CachePool].
type CachePoolMetrics = engine.CachePoolMetrics

// CachePool shares immutable clean value-cache entries and flushed, read-only
// B+tree index pages across multiple [DB] handles in the same process.
//
// Dirty B+tree pages, page allocation, retire queues, and write-back scratch
// stay strictly DB-local inside each DB's private B+tree pager. Closing a DB
// immediately purges all of its entries from both sub-caches.
type CachePool = engine.CachePool

// NewCachePool creates a sharded clean cache pool for sharing across [DB] handles
// via [Options.CachePool]. Invalid budgets or shard counts match [ErrInvalidOptions].
func NewCachePool(opts CachePoolOptions) (*CachePool, error) {
	return engine.NewCachePool(opts)
}

// Package cache implements an unsynchronized, exact global LRU.
package cache

import (
	"math"

	"github.com/anaregdesign/tarp/internal/entrysize"
)

// MetadataBytes is a logical policy charge, not the allocator's actual cost.
const (
	MetadataBytes = entrysize.CacheMetadataBytes
	PageBytes     = 8192
	PageCharge    = PageBytes + 192
)

type entry struct {
	key        string
	value      []byte
	prev, next *entry
}

// Cache requires external serialization. Stored bytes must remain immutable.
type Cache struct {
	items       map[string]*entry
	head, tail  *entry
	used, limit int64
	evictions   uint64
}

func New(limit int64) *Cache {
	return &Cache{items: make(map[string]*entry), limit: limit}
}

func (c *Cache) Bytes() int64 { return c.used }

// Evictions counts entries removed to admit another entry within the byte limit.
func (c *Cache) Evictions() uint64 { return c.evictions }

// Clear releases all entries while retaining the capacity-eviction counter.
func (c *Cache) Clear() {
	*c = Cache{items: make(map[string]*entry), limit: c.limit, evictions: c.evictions}
}

func (c *Cache) Close() {
	c.Clear()
}

// Peek returns immutable cached bytes without changing recency.
func (c *Cache) Peek(key []byte) ([]byte, bool) {
	e, ok := c.items[string(key)]
	if !ok {
		return nil, false
	}
	return e.value, true
}

func (c *Cache) Get(key []byte) ([]byte, bool) {
	e, ok := c.items[string(key)]
	if !ok {
		return nil, false
	}
	if e != c.head {
		c.unlink(e)
		c.front(e)
	}
	return e.value, true
}

// Put takes ownership of immutable bytes when their logical charge fits within
// the cache budget. Oversized entries invalidate any prior cached value for key
// and bypass cache insertion.
func (c *Cache) Put(key string, value []byte) {
	if !entrysize.Representable(uint64(len(key)), uint64(len(value))) {
		c.Delete(key)
		return
	}
	uCharge := entrysize.CacheCharge(uint64(len(key)), uint64(len(value)))
	if c.limit <= 0 || uCharge > uint64(c.limit) {
		c.Delete(key)
		return
	}
	charge := int64(uCharge)
	e := c.items[key]
	if e != nil {
		c.remove(e)
	}
	for c.used > c.limit-charge {
		c.remove(c.tail)
		if c.evictions < math.MaxUint64 {
			c.evictions++
		}
	}
	if e == nil {
		e = new(entry)
	}
	// Both the map and the list share the newly owned key with the index.
	*e = entry{key: key, value: value}
	c.items[key] = e
	c.used += charge
	c.front(e)
}

func (c *Cache) Delete(key string) {
	if e, ok := c.items[key]; ok {
		c.remove(e)
	}
}

func (c *Cache) remove(e *entry) {
	c.unlink(e)
	delete(c.items, e.key)
	c.used -= entrysize.CacheCharge(int64(len(e.key)), int64(len(e.value)))
}

func (c *Cache) unlink(e *entry) {
	if e.prev == nil {
		c.head = e.next
	} else {
		e.prev.next = e.next
	}
	if e.next == nil {
		c.tail = e.prev
	} else {
		e.next.prev = e.prev
	}
}

func (c *Cache) front(e *entry) {
	e.prev, e.next = nil, c.head
	if c.head == nil {
		c.tail = e
	} else {
		c.head.prev = e
	}
	c.head = e
}

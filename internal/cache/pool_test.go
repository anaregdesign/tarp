package cache

import (
	"bytes"
	"testing"
)

func TestPoolBudgetNormalizationAndValidation(t *testing.T) {
	pool, err := NewPool(PoolOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	m := pool.Metrics()
	wantPage := int64(DefaultPoolBudgetBytes) / 4
	wantValue := int64(DefaultPoolBudgetBytes) - wantPage
	if m.TotalBudgetBytes != DefaultPoolBudgetBytes ||
		m.ValueBudgetBytes != wantValue ||
		m.PageBudgetBytes != wantPage ||
		len(pool.valueShards) != DefaultPoolShards {
		t.Fatalf("unexpected default pool metrics: %+v", m)
	}

	for _, bad := range []PoolOptions{
		{TotalBudgetBytes: -1},
		{ValueBudgetBytes: -1},
		{PageBudgetBytes: -1},
		{TotalBudgetBytes: 1 << 20, ValueBudgetBytes: 512 << 10, PageBudgetBytes: 256 << 10},
		{TotalBudgetBytes: 256 << 10, ValueBudgetBytes: 512 << 10},
		{Shards: -1},
		{Shards: 2048},
	} {
		if _, err := NewPool(bad); err == nil {
			t.Fatalf("expected invalid options error for %+v", bad)
		}
	}
}

func TestPoolOversizedBypassInvalidatesPriorEntryAndPurgeDropsToZero(t *testing.T) {
	pool, err := NewPool(PoolOptions{
		ValueBudgetBytes: 16 << 10, // 4 KiB per shard across 4 shards
		PageBudgetBytes:  64 << 10, // 16 KiB per shard across 4 shards
		Shards:           4,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	va, err := pool.OpenValueSpace()
	if err != nil {
		t.Fatal(err)
	}
	vb, err := pool.OpenValueSpace()
	if err != nil {
		t.Fatal(err)
	}
	pa, err := pool.OpenPageSpace()
	if err != nil {
		t.Fatal(err)
	}
	pb, err := pool.OpenPageSpace()
	if err != nil {
		t.Fatal(err)
	}

	va.Put("k", []byte("small-a"))
	vb.Put("k", []byte("small-b"))
	var pageA, pageB [PageBytes]byte
	pageA[0], pageB[0] = 0xAA, 0xBB
	pa.Put(1, &pageA)
	pb.Put(1, &pageB)

	// Overwriting "k" in va with an entry larger than the 4 KiB shard budget
	// must bypass insertion AND invalidate the old "small-a" value without touching vb.
	va.Put("k", bytes.Repeat([]byte("L"), 8<<10))
	if got, ok := va.Get([]byte("k")); ok || got != nil {
		t.Fatalf("stale cached value after oversized overwrite: %q, %v", got, ok)
	}
	if got, ok := vb.Get([]byte("k")); !ok || string(got) != "small-b" {
		t.Fatalf("sibling value space affected: %q, %v", got, ok)
	}

	// Re-insert into va, clear va & pa, verify immediate zero-ABA purge.
	va.Put("k", []byte("epoch1"))
	va.Clear()
	if _, ok := va.Get([]byte("k")); ok {
		t.Fatal("stale value visible after Clear")
	}
	pa.Clear()
	if got, ok := pa.Get(1); ok || got != nil {
		t.Fatal("stale page visible after Clear")
	}
	if got, ok := pb.Get(1); !ok || got[0] != 0xBB {
		t.Fatal("sibling page space affected by pa.Clear")
	}

	va.Close()
	pa.Close()
	vb.Close()
	pb.Close()

	after := pool.Metrics()
	if after.ValueBytes != 0 || after.ValueEntries != 0 || after.PageBytes != 0 || after.PageEntries != 0 {
		t.Fatalf("expected 0 orphan bytes after closing all spaces, got %+v", after)
	}
}

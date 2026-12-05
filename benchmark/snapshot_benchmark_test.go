package benchmark

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/anaregdesign/tarp"
	"github.com/anaregdesign/tarp/internal/cache"
)

// Cold refers to the Tarp value cache, not the OS page cache.
func BenchmarkSnapshotPointRead(b *testing.B) {
	for _, state := range []string{"hot", "cold", "aged"} {
		for _, size := range []int{1 << 10, 4 << 10, 32 << 10} {
			for _, method := range []string{"owned", "scratch"} {
				b.Run(fmt.Sprintf("%s/%dKiB/%s", state, size>>10, method), func(b *testing.B) {
					benchmarkSnapshotPointRead(b, state, size, method == "scratch")
				})
			}
		}
	}
}

func benchmarkSnapshotPointRead(b *testing.B, state string, size int, scratch bool) {
	const keyBytes = 1
	// Two alternating keys force consecutive misses in a one-entry LRU.
	opts := tarp.Options{ValueCacheBudgetBytes: int64(cache.MetadataBytes + keyBytes + size)}
	db, err := tarp.Open(b.TempDir(), opts)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := db.Close(); err != nil {
			b.Error(err)
		}
	})
	keys := [][]byte{[]byte("a")}
	if state == "cold" {
		keys = append(keys, []byte("b"))
	}
	values := make([][]byte, len(keys))
	for i, key := range keys {
		values[i] = bytes.Repeat(key, size)
		if err := db.Put(key, values[i]); err != nil {
			b.Fatal(err)
		}
	}
	snapshot, err := db.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := snapshot.Close(); err != nil {
			b.Error(err)
		}
	})
	if state == "aged" {
		if err := db.Put(keys[0], bytes.Repeat([]byte("x"), size)); err != nil {
			b.Fatal(err)
		}
	}

	ctx := b.Context()
	read := func(key []byte) ([]byte, error) {
		return snapshot.GetContext(ctx, key)
	}
	if scratch {
		dst := make([]byte, 0, size)
		read = func(key []byte) ([]byte, error) {
			return snapshot.GetAppendContext(ctx, dst[:0], key)
		}
	}
	for i, key := range keys {
		if got, err := read(key); err != nil || !bytes.Equal(got, values[i]) {
			b.Fatalf("warmup %q: returned %d bytes, %v", key, len(got), err)
		}
	}
	before := db.Stats()
	b.ReportAllocs()
	b.SetBytes(int64(size))
	i := 0
	var got []byte
	for b.Loop() {
		got, err = read(keys[i])
		if err != nil {
			b.Fatal(err)
		}
		i++
		if i == len(keys) {
			i = 0
		}
	}
	if !bytes.Equal(got, values[(i+len(keys)-1)%len(keys)]) {
		b.Fatal("read returned the wrong captured value")
	}
	var hits, misses uint64
	switch state {
	case "hot":
		hits = uint64(b.N)
	case "cold":
		misses = uint64(b.N)
	}
	after := db.Stats()
	if after.ValueCache.Hits-before.ValueCache.Hits != hits ||
		after.ValueCache.Misses-before.ValueCache.Misses != misses ||
		after.WriteCommits != before.WriteCommits {
		b.Fatalf("unexpected timed workload: before=%+v after=%+v N=%d", before, after, b.N)
	}
}

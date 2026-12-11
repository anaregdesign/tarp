package tarp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/anaregdesign/tarp"
)

func TestCachePoolSharesAcrossConcurrentDBsAndPurgesOnClose(t *testing.T) {
	const (
		numDBs      = 16
		totalBudget = 4 << 20 // 3 MiB values, 1 MiB pages across 16 shards
	)
	pool, err := tarp.NewCachePool(tarp.CachePoolOptions{
		TotalBudgetBytes: totalBudget,
		Shards:           16,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	root := t.TempDir()
	dbs := make([]*tarp.DB, numDBs)
	dirs := make([]string, numDBs)
	for i := range numDBs {
		dirs[i] = filepath.Join(root, fmt.Sprintf("db-%02d", i))
		db, err := tarp.Open(dirs[i], tarp.Options{
			CachePool:              pool,
			BTreeMemoryBudgetBytes: 1 << 20,
			TargetSegmentBytes:     128 << 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		dbs[i] = db
	}

	var wg sync.WaitGroup
	errCh := make(chan error, numDBs)
	for id := range numDBs {
		wg.Add(1)
		go func(dbIdx int) {
			defer wg.Done()
			db := dbs[dbIdx]
			ctx := context.Background()
			const keysPerDB = 80
			expected := make(map[string][]byte, keysPerDB)

			for k := range keysPerDB {
				key := fmt.Sprintf("s%02d-k%04d", dbIdx, k)
				val := fmt.Appendf(nil, "v1-db%02d-key%04d-%s", dbIdx, k, bytes.Repeat([]byte("x"), 96))
				if err := db.Put([]byte(key), val); err != nil {
					errCh <- err
					return
				}
				expected[key] = val
			}

			// Exercise BatchGet with duplicate keys (shard-safe batch lookup dedup).
			batchKeys := [][]byte{
				fmt.Appendf(nil, "s%02d-k0001", dbIdx),
				fmt.Appendf(nil, "s%02d-k0001", dbIdx),
				fmt.Appendf(nil, "s%02d-k0040", dbIdx),
				[]byte("absent-key"),
			}
			res, err := db.BatchGet(batchKeys)
			if err != nil {
				errCh <- err
				return
			}
			if len(res) != 4 || !res[0].Found || !res[1].Found || !bytes.Equal(res[0].Value, res[1].Value) || !res[2].Found || res[3].Found {
				errCh <- fmt.Errorf("unexpected BatchGet results on db %d", dbIdx)
				return
			}

			// Overwrite and delete subsets, then Compact or ApplyStaged to exercise epoch invalidation & purge.
			for k := 0; k < keysPerDB; k += 3 {
				key := fmt.Sprintf("s%02d-k%04d", dbIdx, k)
				val := fmt.Appendf(nil, "v2-db%02d-key%04d-%s", dbIdx, k, bytes.Repeat([]byte("y"), 112))
				if err := db.Put([]byte(key), val); err != nil {
					errCh <- err
					return
				}
				expected[key] = val
			}
			delKey := fmt.Sprintf("s%02d-k0002", dbIdx)
			if err := db.Delete([]byte(delKey)); err != nil {
				errCh <- err
				return
			}
			delete(expected, delKey)

			if dbIdx%2 == 0 {
				if _, err := db.Compact(ctx, tarp.WithKeyOrder()); err != nil {
					errCh <- err
					return
				}
			} else {
				stagedKey := fmt.Sprintf("s%02d-k9999", dbIdx)
				stagedVal := fmt.Appendf(nil, "staged-%02d", dbIdx)
				err := db.ApplyStaged(ctx, func(yield func(tarp.StagedMutation, error) bool) {
					yield(tarp.StagedMutation{Key: []byte(stagedKey), Value: stagedVal}, nil)
				})
				if err != nil {
					errCh <- err
					return
				}
				expected[stagedKey] = stagedVal
			}

			// Verify pool budget invariants mid-flight and exact key/value reads (zero ABA stale hits).
			m := pool.Metrics()
			if m.ValueBytes > m.ValueBudgetBytes || m.PageBytes > m.PageBudgetBytes ||
				m.ValueBytes+m.PageBytes > m.TotalBudgetBytes {
				errCh <- fmt.Errorf("pool budget exceeded: %+v", m)
				return
			}
			for pass := range 2 {
				for key, want := range expected {
					got, err := db.Get([]byte(key))
					if err != nil {
						errCh <- fmt.Errorf("pass %d db %d key %s: %w", pass, dbIdx, key, err)
						return
					}
					if !bytes.Equal(got, want) {
						errCh <- fmt.Errorf("pass %d db %d key %s mismatch: got %q want %q", pass, dbIdx, key, got, want)
						return
					}
				}
			}
			if _, err := db.Get([]byte(delKey)); !errors.Is(err, tarp.ErrNotFound) {
				errCh <- fmt.Errorf("deleted key %s returned %v", delKey, err)
				return
			}
		}(id)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	activeMetrics := pool.Metrics()
	if activeMetrics.ValueHits == 0 {
		t.Fatalf("expected shared value cache hits across 16 DBs, got %+v", activeMetrics)
	}

	// Closing every DB must immediately purge its clean values and clean pages to 0 orphan bytes.
	for i, db := range dbs {
		if err := db.Close(); err != nil {
			t.Fatalf("close db %d: %v", i, err)
		}
	}
	closedMetrics := pool.Metrics()
	if closedMetrics.ValueBytes != 0 || closedMetrics.ValueEntries != 0 ||
		closedMetrics.PageBytes != 0 || closedMetrics.PageEntries != 0 {
		t.Fatalf("expected 0 bytes/entries retained after closing all DBs, got %+v", closedMetrics)
	}

	// Reopen one DB with Indexed validation so B+tree clean base/overlay reads hit shared PageSpace.
	reopened, err := tarp.OpenExisting(context.Background(), dirs[0], tarp.Options{
		CachePool:              pool,
		OpenValidation:         tarp.Indexed,
		BTreeMemoryBudgetBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		for k, err := range reopened.KeysRange(context.Background(), nil, nil) {
			if err != nil {
				t.Fatal(err)
			}
			if len(k) == 0 {
				t.Fatal("empty key")
			}
		}
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
	afterReopenClose := pool.Metrics()
	if afterReopenClose.PageHits == 0 && afterReopenClose.PageMisses == 0 {
		t.Fatalf("expected shared B+tree page cache activity on Indexed reopen, got %+v", afterReopenClose)
	}
	if afterReopenClose.ValueBytes != 0 || afterReopenClose.PageBytes != 0 {
		t.Fatalf("expected 0 retained bytes after closing reopened DB, got %+v", afterReopenClose)
	}
}

func TestCachePoolDirtySpillIsolatesSiblingDB(t *testing.T) {
	pool, err := tarp.NewCachePool(tarp.CachePoolOptions{
		ValueBudgetBytes: 2 << 20,
		PageBudgetBytes:  2 << 20,
		Shards:           8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	// DB A has the minimum 1 MiB local B+tree budget and writes a large batch
	// that forces dirty B+tree page write-back to its private s.file scratch.
	dbA, err := tarp.Open(t.TempDir(), tarp.Options{
		CachePool:              pool,
		BTreeMemoryBudgetBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dbA.Close()

	dbB, err := tarp.Open(t.TempDir(), tarp.Options{
		CachePool:              pool,
		BTreeMemoryBudgetBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dbB.Close()

	for i := range 200 {
		k := fmt.Sprintf("b-key-%04d", i)
		v := fmt.Sprintf("b-val-%04d", i)
		if err := dbB.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}

	// Concurrently spill dirty pages in DB A while reading & scanning DB B.
	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		var wb tarp.WriteBatch
		for round := range 4 {
			wb.Reset()
			for i := range 2500 {
				key := fmt.Appendf(nil, "a-heavy-%02d-%05d-%s", round, i, bytes.Repeat([]byte("k"), 96))
				wb.Put(key, []byte("dirty-spill"))
			}
			if err := dbA.Apply(&wb); err != nil {
				errCh <- err
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for pass := range 10 {
			count := 0
			for entry, err := range dbB.ScanRange(context.Background(), nil, nil) {
				if err != nil {
					errCh <- err
					return
				}
				wantKey := fmt.Sprintf("b-key-%04d", count)
				wantVal := fmt.Sprintf("b-val-%04d", count)
				if string(entry.Key) != wantKey || string(entry.Value) != wantVal {
					errCh <- fmt.Errorf("pass %d entry %d corrupted: got (%q, %q)", pass, count, entry.Key, entry.Value)
					return
				}
				count++
			}
			if count != 200 {
				errCh <- fmt.Errorf("expected 200 keys in dbB, got %d", count)
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestOversizedCacheEntryBypassesCacheAndInvalidatesPriorValue(t *testing.T) {
	t.Run("standalone", func(t *testing.T) {
		dir := t.TempDir()
		db, err := tarp.Open(dir, tarp.Options{
			ValueCacheBudgetBytes: 256, // tiny local value cache
			MaxRecordBytes:        256 << 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		key := []byte("hot")
		if err := db.Put(key, []byte("small-cached")); err != nil {
			t.Fatal(err)
		}
		if got, err := db.Get(key); err != nil || string(got) != "small-cached" {
			t.Fatalf("initial get = %q, %v", got, err)
		}

		large := bytes.Repeat([]byte("Z"), 128<<10)
		if err := db.Put(key, large); err != nil {
			t.Fatalf("Put up to MaxRecordBytes failed despite smaller ValueCacheBudgetBytes: %v", err)
		}
		got, err := db.Get(key)
		if err != nil || !bytes.Equal(got, large) {
			t.Fatalf("Get after oversized overwrite returned stale or wrong bytes (len=%d, err=%v)", len(got), err)
		}

		backupDir := filepath.Join(t.TempDir(), "backup")
		if err := db.Backup(context.Background(), backupDir); err != nil {
			t.Fatal(err)
		}
		info, err := tarp.VerifyBackup(context.Background(), backupDir)
		if err != nil {
			t.Fatal(err)
		}
		restoreOpts := tarp.Options{ValueCacheBudgetBytes: 256, MaxRecordBytes: 256 << 10}
		if err := info.CheckLimits(restoreOpts.RestoreLimits()); err != nil {
			t.Fatalf("CheckLimits rejected valid MaxRecordBytes: %v", err)
		}
		restoredDir := filepath.Join(t.TempDir(), "restored")
		if err := tarp.Restore(context.Background(), tarp.RestoreRequest{
			Source:      backupDir,
			Destination: restoredDir,
			Limits:      restoreOpts.RestoreLimits(),
		}); err != nil {
			t.Fatalf("Restore failed: %v", err)
		}
		restored, err := tarp.OpenExisting(context.Background(), restoredDir, restoreOpts)
		if err != nil {
			t.Fatal(err)
		}
		defer restored.Close()
		if got, err := restored.Get(key); err != nil || !bytes.Equal(got, large) {
			t.Fatalf("restored Get mismatch: len=%d, err=%v", len(got), err)
		}
	})

	t.Run("shared_pool", func(t *testing.T) {
		pool, err := tarp.NewCachePool(tarp.CachePoolOptions{
			ValueBudgetBytes: 64 << 10, // 4 KiB per shard across 16 shards
			PageBudgetBytes:  256 << 10,
			Shards:           16,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()

		db, err := tarp.Open(t.TempDir(), tarp.Options{
			CachePool:      pool,
			MaxRecordBytes: 512 << 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		key := []byte("shared-hot")
		if err := db.Put(key, []byte("cached-in-shard")); err != nil {
			t.Fatal(err)
		}
		if got, err := db.Get(key); err != nil || string(got) != "cached-in-shard" {
			t.Fatalf("initial pooled get = %q, %v", got, err)
		}

		// Exceed both the 4 KiB shard budget and the 64 KiB total value budget while staying <= MaxRecordBytes.
		huge := bytes.Repeat([]byte("P"), 192<<10)
		if err := db.Put(key, huge); err != nil {
			t.Fatalf("pooled Put up to MaxRecordBytes failed: %v", err)
		}
		got, err := db.Get(key)
		if err != nil || !bytes.Equal(got, huge) {
			t.Fatalf("pooled Get after oversized overwrite returned len=%d, err=%v", len(got), err)
		}
	})
}

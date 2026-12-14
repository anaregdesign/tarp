package engine

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anaregdesign/tarp/internal/storage"
)

// Hold the first single writer at its data sync so the following callers
// arrive in a deterministic order without depending on timer coalescing.
func queuedCommits(t *testing.T, db *DB, gate, release chan struct{}, calls ...func() error) []error {
	t.Helper()
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	done := make(chan error, 1)
	go func() { done <- db.Put([]byte("gate"), make([]byte, 128)) }()
	select {
	case <-gate:
	case <-time.After(5 * time.Second):
		t.Fatal("first writer did not enter data sync")
	}
	await := enqueueCommits(t, db, calls)
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	return await()
}

func enqueueCommits(t *testing.T, db *DB, calls []func() error) func() []error {
	t.Helper()
	results := make([]error, len(calls))
	var wg sync.WaitGroup
	for i, call := range calls {
		wg.Go(func() { results[i] = call() })
		deadline := time.Now().Add(5 * time.Second)
		for {
			db.commits.mu.Lock()
			queued := len(db.commits.pending)
			db.commits.mu.Unlock()
			if queued == i+1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("queued = %d, want %d", queued, i+1)
			}
			time.Sleep(time.Millisecond)
		}
	}
	return func() []error {
		wg.Wait()
		return results
	}
}

func TestGroupCommitSerializesCallsAtOneFrontier(t *testing.T) {
	for _, mode := range []IndexMode{IndexBTree, IndexMemory} {
		for _, rotate := range []bool{false, true} {
			t.Run(fmt.Sprintf("mode-%d/rotation-%t", mode, rotate), func(t *testing.T) {
				gate, release := make(chan struct{}), make(chan struct{})
				var appends, renames atomic.Int32
				opts := Options{IndexMode: mode, CommitTelemetry: true}
				if rotate {
					opts.MaxRecordBytes = 200
					opts.TargetSegmentBytes = 530
				}
				db := newTestDBWithHooks(t, opts, &storage.IO{Hook: func(point string) error {
					if point == "data.sync:before" && appends.Add(1) == 1 {
						close(gate)
						<-release
					}
					if point == "current.rename:before" {
						renames.Add(1)
					}
					return nil
				}}, parkedMaintenance())
				renames.Store(0)
				snap, err := db.Snapshot()
				if err != nil {
					t.Fatal(err)
				}
				defer snap.Close()
				x, y, z := []byte("x"), []byte("y"), []byte("z")
				got := queuedCommits(t, db, gate, release,
					func() error { return db.Put(x, []byte("one")) },
					func() error { return db.BatchDelete([][]byte{x, x, z}) },
					func() error { return db.Delete(x) },
					func() error {
						return db.ApplyMixed(2, func(i int) MixedOp { return []MixedOp{{Key: x, Delete: true}, {Key: y, Value: []byte("two")}}[i] })
					},
					func() error { return db.BatchPut([]Entry{{x, []byte("three")}, {x, []byte("four")}}) },
					func() error { return db.Delete(y) },
				)
				for i, err := range got {
					if i == 1 {
						var bad *BatchKeyError
						if !errors.As(err, &bad) || bad.Index != 2 || !errors.Is(err, ErrNotFound) {
							t.Fatalf("missing third Delete = %v", err)
						}
					} else if err != nil {
						t.Fatalf("write %d = %v", i, err)
					}
				}
				if s := db.Stats(); s.WriteGroups != 2 || s.WriteCommits != 6 || s.WrittenRecords != 7 || s.LiveKeys != 2 || s.TombstoneBytes != 98 {
					t.Fatalf("stats: %+v", s)
				}
				if n := renames.Load(); n != 2 {
					t.Fatalf("current publications = %d", n)
				}
				if n := appends.Load(); (!rotate && n != 2) || (rotate && n != 1) {
					t.Fatalf("ordinary sync count = %d", n)
				}
				if _, err := snap.Get(x); !errors.Is(err, ErrNotFound) {
					t.Fatalf("old snapshot = %v", err)
				}
				wantValue(t, db, "x", "four")
				if _, err := db.Get(y); !errors.Is(err, ErrNotFound) {
					t.Fatalf("deleted y = %v", err)
				}
				if err := snap.Close(); err != nil {
					t.Fatal(err)
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				reopened, err := Open(db.store.Dir, opts)
				if err != nil {
					t.Fatal(err)
				}
				defer reopened.Close()
				wantValue(t, reopened, "x", "four")
				if _, err := reopened.Get(y); !errors.Is(err, ErrNotFound) {
					t.Fatalf("recovered y = %v", err)
				}
			})
		}
	}
}

func TestGroupCommitFaultsStopEveryPublisher(t *testing.T) {
	for _, tc := range []struct {
		point    string
		outcome  Outcome
		selected bool
	}{
		{"data.sync:before", NotApplied, false},
		{"current.rename:before", Unknown, false},
		{"current.rename:after", Unknown, true},
		{"current.dirsync:after", Unknown, true},
	} {
		t.Run(tc.point, func(t *testing.T) {
			gate, release := make(chan struct{}), make(chan struct{})
			var syncs atomic.Int32
			fail := errors.New("cut")
			db := newTestDBWithHooks(t, Options{}, &storage.IO{Hook: func(point string) error {
				if point == "data.sync:before" && syncs.Add(1) == 1 {
					close(gate)
					<-release
				}
				if point == tc.point && syncs.Load() == 2 {
					return fail
				}
				return nil
			}}, parkedMaintenance())
			a, b := []byte("a"), []byte("b")
			got := queuedCommits(t, db, gate, release,
				func() error { return db.Put(a, []byte("A")) },
				func() error { return db.BatchPut([]Entry{{b, []byte("B")}}) },
				func() error { return db.Delete([]byte("absent")) },
				func() error { return db.Delete(a) },
				func() error { return db.Delete(a) },
			)
			for i, err := range got {
				if i == 2 {
					if !errors.Is(err, ErrNotFound) {
						t.Fatalf("independent missing = %v", err)
					}
					continue
				}
				want := tc.outcome
				if i == 4 {
					want = NotApplied
				}
				var op *OpError
				if !errors.As(err, &op) || op.Outcome != want || !errors.Is(err, fail) {
					t.Fatalf("request %d = %v, want %v", i, err, want)
				}
			}
			if err := db.Put(a, a); !errors.Is(err, ErrUnhealthy) {
				t.Fatalf("continued after failure: %v", err)
			}
			_ = db.Close()
			db2, err := Open(db.store.Dir, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db2.Close()
			wantValue(t, db2, "gate", string(make([]byte, 128)))
			if _, err := db2.Get(a); !errors.Is(err, ErrNotFound) {
				t.Fatalf("partial group recovered: %v", err)
			}
			if tc.selected {
				wantValue(t, db2, "b", "B")
			} else if _, err := db2.Get(b); !errors.Is(err, ErrNotFound) {
				t.Fatalf("unselected b recovered: %v", err)
			}
		})
	}
}

func TestGroupQueuePressureAndSegmentLimit(t *testing.T) {
	db := newTestDBWithHooks(t, Options{MaxRecordBytes: 100, TargetSegmentBytes: 180}, nil, parkedMaintenance())
	const n = maxQueuedCalls*2 + 1
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			key := fmt.Appendf(nil, "k%04d", i)
			if err := db.Put(key, nil); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if s := db.Stats(); s.LiveKeys != n || s.WriteCommits != n || s.WriteGroups < (n+1)/2 {
		t.Fatalf("segment overfill or lost calls: %+v", s)
	}
}

func TestGroupCommitTelemetryCountsOneSyncAfterRejectedLeader(t *testing.T) {
	gate, release := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	db := newTestDBWithHooks(t, Options{CommitTelemetry: true}, &storage.IO{Hook: func(point string) error {
		if point == "data.sync:before" && first.CompareAndSwap(false, true) {
			close(gate)
			<-release
		}
		return nil
	}}, parkedMaintenance())
	errs := queuedCommits(t, db, gate, release,
		func() error { return db.Delete([]byte("missing")) },
		func() error { return db.Put([]byte("x"), []byte("one")) },
		func() error { return db.Put([]byte("y"), []byte("two")) },
	)
	if !errors.Is(errs[0], ErrNotFound) || errs[1] != nil || errs[2] != nil {
		t.Fatal(errs)
	}
	var syncs, joined uint64
	for _, s := range db.CommitStats().Series {
		if s.Phase == "data_sync" && s.Outcome == "committed" {
			syncs += s.Count
		}
		if s.Phase == "writer_wait" && s.Path == "joined" && s.Outcome == "committed" {
			joined += s.Count
		}
	}
	if syncs != 2 || joined != 1 {
		t.Fatalf("syncs=%d joined=%d", syncs, joined)
	}
}

package engine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/anaregdesign/tarp/internal/storage"
)

func TestStagedApplyReopensFromHeaderOnlyActiveLog(t *testing.T) {
	for _, count := range []int{1, 2} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			db := newTestDBWithHooks(t, testOptions(), nil, parkedMaintenance())
			value := strings.Repeat("v", 72)
			if err := db.ApplyStaged(t.Context(), func(yield func(MixedOp, error) bool) {
				for i := range count {
					if !yield(MixedOp{Key: []byte{byte('a' + i)}, Value: []byte(value)}, nil) {
						return
					}
				}
			}); err != nil {
				t.Fatal(err)
			}
			if stats := db.Stats(); stats.SelectedSegments != uint64(count) || stats.LiveKeys != uint64(count) {
				t.Fatalf("staged files = %+v", stats)
			}
			// Reopen the raw published selection. Close would write a new
			// checkpoint and could hide an invalid staged catalog transition.
			reopened := openRefreshFixture(t, db)
			if got := reopened.RecoveryInfo().LastUserSequence; got != uint64(count) {
				t.Fatalf("recovered sequence = %d, want %d", got, count)
			}
			for i := range count {
				wantValue(t, reopened, string(rune('a'+i)), value)
			}
			checkStatsAgainstReplay(t, reopened)
		})
	}
}

func TestStagedApplyUsesLatestLayoutAfterConcurrentCompaction(t *testing.T) {
	db := newTestDBWithHooks(t, testOptions(), nil, parkedMaintenance())
	mustPut(t, db, "before", "initial")
	first, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- db.ApplyStaged(t.Context(), func(yield func(MixedOp, error) bool) {
			if yield(MixedOp{Key: []byte("before"), Delete: true}, nil) {
				close(first)
				<-release
				yield(MixedOp{Key: []byte("progress"), Value: []byte("committed")}, nil)
			}
		})
	}()
	select {
	case <-first:
	case err := <-done:
		t.Fatalf("staging returned before the first record: %v", err)
	}
	released := false
	defer func() {
		if !released {
			close(release)
			<-done
		}
	}()
	err := db.ApplyStaged(t.Context(), func(func(MixedOp, error) bool) {
		t.Error("a competing staged stream was consumed")
	})
	if !errors.Is(err, ErrBusy) {
		t.Fatalf("competing staged commit: %v", err)
	}
	mustPut(t, db, "concurrent", "keep")
	if _, err := db.CompactByKey(t.Context()); err != nil {
		t.Fatal(err)
	}
	close(release)
	released = true
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	db = openRefreshFixture(t, db)
	wantValue(t, db, "concurrent", "keep")
	wantValue(t, db, "progress", "committed")
	if _, err := db.Get([]byte("before")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("staged Delete after compaction: %v", err)
	}
	checkStatsAgainstReplay(t, db)
}

func TestStagedApplySelectorFailurePreservesWholeCommit(t *testing.T) {
	for _, tc := range []struct {
		point   string
		outcome Outcome
	}{
		{"staged.current.write:before", NotApplied},
		{"staged.current.rename:after", Unknown},
	} {
		t.Run(tc.point, func(t *testing.T) {
			armed := false
			fs := &storage.IO{Hook: func(point string) error {
				if armed && point == tc.point {
					armed = false
					return syscall.ENOSPC
				}
				return nil
			}}
			db := newTestDBWithHooks(t, testOptions(), fs, parkedMaintenance())
			mustPut(t, db, "a", "old-a")
			mustPut(t, db, "b", "old-b")
			if err := db.CheckpointIndex(t.Context()); err != nil {
				t.Fatal(err)
			}
			before := db.store.Current
			files := directoryBytes(t, db.store.Dir)
			prior := db.store.Catalog.Index
			value := strings.Repeat("v", 72)
			mutations := func(yield func(MixedOp, error) bool) {
				if !yield(MixedOp{Key: []byte("a"), Delete: true}, nil) {
					return
				}
				for _, key := range []string{"b", "c", "d"} {
					if !yield(MixedOp{Key: []byte(key), Value: []byte(value)}, nil) {
						return
					}
				}
			}

			releases := 0
			acquire := func(_ context.Context, scratch syscall.RawConn, _ uint64) (func(), error) {
				if err := scratch.Control(func(uintptr) {}); err != nil {
					t.Fatalf("acquiring lease without a live scratch fd: %v", err)
				}
				return func() {
					// Probe the internal connection only to assert Tarp has
					// already closed it before returning the lease.
					called := false
					if err := scratch.Control(func(uintptr) { called = true }); err == nil || called {
						t.Errorf("releasing lease before closing scratch: %v", err)
					}
					releases++
				}, nil
			}
			armed = true
			err := db.ApplyStagedWithInputLease(t.Context(), mutations, 1024, acquire)
			if releases != 1 {
				t.Fatalf("failed selector released the input lease %d times", releases)
			}
			var op *OpError
			if armed || !errors.Is(err, ErrNoSpace) || !errors.As(err, &op) || op.Outcome != tc.outcome {
				t.Fatalf("injected error returned %v, want %s", err, tc.outcome)
			}
			if tc.outcome == NotApplied {
				if db.health() != nil || db.store.Current != before || !maps.Equal(files, directoryBytes(t, db.store.Dir)) {
					t.Fatalf("unapplied commit changed health, frontier or files: %v", db.health())
				}
				old := openRefreshFixture(t, db)
				if got := old.RecoveryInfo().LastUserSequence; got != before.LastUserSequence {
					t.Fatalf("unapplied commit reopened at sequence %d", got)
				}
				wantValue(t, old, "a", "old-a")
				wantValue(t, old, "b", "old-b")
				if _, err := old.Get([]byte("c")); !errors.Is(err, ErrNotFound) {
					t.Fatalf("old selection exposes new key: %v", err)
				}
				if err := db.ApplyStagedWithInputLease(t.Context(), mutations, 1024, acquire); err != nil {
					t.Fatalf("retry failed: %v", err)
				}
				if releases != 2 {
					t.Fatalf("committed retry released the input lease %d times total", releases)
				}
				checkStatsAgainstReplay(t, db)
			} else {
				if !errors.Is(err, ErrCommitUncertain) || !errors.Is(db.health(), ErrUnhealthy) {
					t.Fatalf("uncertain selection returned %v, health %v", err, db.health())
				}
			}

			reopened := openRefreshFixture(t, db)
			info := reopened.RecoveryInfo()
			if info.Path != RecoveryFastCheckpointReplay || info.CheckpointID != prior.ID || info.CoveredSequence != before.LastUserSequence ||
				info.LastUserSequence != before.LastUserSequence+4 {
				t.Fatalf("staged commit replay over earlier INDEX: %+v", info)
			}
			if _, err := reopened.Get([]byte("a")); !errors.Is(err, ErrNotFound) {
				t.Fatalf("reopen exposes removed key: %v", err)
			}
			for _, key := range []string{"b", "c", "d"} {
				wantValue(t, reopened, key, value)
			}
			checkStatsAgainstReplay(t, reopened)
		})
	}
}

func TestStagedDataLeaseKeepsUnresolvedChargeThroughRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, fail, cleanup string
		outcome             Outcome
		resolved, selected  bool
	}{
		{name: "committed", resolved: true, selected: true},
		{name: "lease refused", fail: "acquire", outcome: NotApplied, resolved: true},
		{name: "candidate removed", fail: "staged.current.write:before", outcome: NotApplied, resolved: true},
		{name: "candidate unlink failed", fail: "staged.current.write:before", cleanup: "staged.discard.data:before", outcome: NotApplied},
		{name: "cleanup sync failed", fail: "staged.data.sync:after", cleanup: "staged.discard.dirsync:after", outcome: NotApplied},
		{name: "uncertain old selector", fail: "staged.current.rename:before", outcome: Unknown},
		{name: "uncertain new selector", fail: "staged.current.rename:after", outcome: Unknown, selected: true},
		{name: "known commit with late error", fail: "staged.old-active.close:after", outcome: Committed, resolved: true, selected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeErr := errors.New("write failure")
			cleanupErr := errors.New("cleanup failure")
			var armed, cleanupArmed, held atomic.Bool
			var dataWritten atomic.Int64
			var dir string
			var initialFiles map[string]string
			candidateFiles := make(map[string]bool)
			fs := &storage.IO{
				Hook: func(point string) error {
					if point == "staged.data.sync:before" {
						for name := range directoryBytes(t, dir) {
							if _, existed := initialFiles[name]; strings.HasPrefix(name, "DATA-") && !existed {
								candidateFiles[name] = true
							}
						}
					}
					if strings.HasPrefix(point, "staged.") && !held.Load() {
						t.Errorf("reservation released during %s", point)
					}
					if point == tc.fail && armed.CompareAndSwap(true, false) {
						return writeErr
					}
					if point == tc.cleanup && cleanupArmed.CompareAndSwap(true, false) {
						return cleanupErr
					}
					return nil
				},
				Wrote: func(point string, bytes int) {
					if point == "staged.data.write" {
						if !held.Load() {
							t.Error("candidate DATA written without lease")
						}
						dataWritten.Add(int64(bytes))
					}
				},
			}
			options := testOptions()
			db := newTestDBWithHooks(t, options, fs, parkedMaintenance())
			dir = db.store.Dir
			mustPut(t, db, "prior", "keep")
			initialFiles = directoryBytes(t, dir)
			armed.Store(tc.fail != "" && tc.fail != "acquire")
			cleanupArmed.Store(tc.cleanup != "")
			finishes := 0
			value := strings.Repeat("v", 72)
			err := db.ApplyStagedWithLeases(t.Context(), func(yield func(MixedOp, error) bool) {
				if yield(MixedOp{Key: []byte("a"), Value: []byte(value)}, nil) {
					yield(MixedOp{Key: []byte("b"), Value: []byte(value)}, nil)
				}
			}, StagedApplyLeases{AcquireData: func(_ context.Context, _ syscall.RawConn, maxBytes, maxFiles uint64) (func(bool), error) {
				if dataWritten.Load() != 0 || !maps.Equal(initialFiles, directoryBytes(t, dir)) {
					t.Error("candidate DATA existed before its lease")
				}
				if maxBytes != 2*(64+48+1+72) || maxFiles != 2 {
					t.Errorf("DATA bounds = %d/%d", maxBytes, maxFiles)
				}
				held.Store(true)
				finish := func(resolved bool) {
					finishes++
					if resolved != tc.resolved {
						t.Errorf("DATA resolved = %t; want %t", resolved, tc.resolved)
					}
					if resolved {
						held.Store(false)
					}
				}
				if tc.fail == "acquire" {
					return finish, writeErr
				}
				return finish, nil
			}})
			if finishes != 1 || armed.Load() || cleanupArmed.Load() || held.Load() == tc.resolved {
				t.Fatalf("fault or custody mismatch, finish=%d, held=%t, err=%v", finishes, held.Load(), err)
			}
			if tc.fail == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				var op *OpError
				if !errors.As(err, &op) || op.Outcome != tc.outcome || !errors.Is(err, writeErr) ||
					(tc.cleanup != "" && !errors.Is(err, cleanupErr)) {
					t.Fatalf("unexpected outcome: %v; want %s", err, tc.outcome)
				}
			}
			if tc.fail == "acquire" && dataWritten.Load() != 0 {
				t.Fatal("DATA bytes were written despite refusing the lease")
			}
			if tc.outcome == NotApplied && tc.resolved && !maps.Equal(initialFiles, directoryBytes(t, dir)) {
				t.Fatal("resolved failure retained candidate files")
			}
			if err := db.Close(); err != nil && tc.outcome != Unknown {
				t.Fatalf("close: %v", err)
			}
			reopened, err := openDB(t.Context(), dir, options, true, false, nil, parkedMaintenance())
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			wantValue(t, reopened, "prior", "keep")
			for _, key := range []string{"a", "b"} {
				if tc.selected {
					wantValue(t, reopened, key, value)
				} else if _, err := reopened.Get([]byte(key)); !errors.Is(err, ErrNotFound) {
					t.Fatalf("reopen after unpublished DATA exposes %q: %v", key, err)
				}
			}
			if !tc.selected {
				for name := range directoryBytes(t, dir) {
					if candidateFiles[name] {
						t.Fatalf("reopen retained unselected DATA: %s", name)
					}
				}
			}
			if !tc.resolved && !held.Swap(false) {
				t.Error("caller lost custody before validated reopen")
			}
		})
	}
}

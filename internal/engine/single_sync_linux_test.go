//go:build tarpsinglesync && (amd64 || arm64)

package engine

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/anaregdesign/tarp/internal/storage"
)

func TestSingleSyncGroupVisibilityAndFailureFence(t *testing.T) {
	t.Setenv("TARP_SINGLE_SYNC_MEDIA", "ordered-xattr")
	for _, failure := range []string{"", "selector.write:before", "selector.write:after", "data.sync:before", "data.sync:after"} {
		t.Run(failure, func(t *testing.T) {
			gate, release := make(chan struct{}), make(chan struct{})
			var syncs, selectors, renames atomic.Int32
			db := newTestDBWithHooks(t, Options{IndexMode: IndexMemory}, &storage.IO{Hook: func(p string) error {
				if p == "selector.write:before" {
					selectors.Add(1)
				}
				if p == "current.rename:before" {
					renames.Add(1)
				}
				if p == "data.sync:before" && syncs.Add(1) == 1 {
					close(gate)
					<-release
				}
				if p == failure && selectors.Load() == 2 {
					return syscall.ENOSPC
				}
				return nil
			}}, parkedMaintenance())
			renames.Store(0)
			snap, err := db.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			defer snap.Close()
			key := []byte("k")
			results := queuedCommits(t, db, gate, release,
				func() error { return db.Put(key, []byte("one")) },
				func() error { return db.Put(key, []byte("two")) },
				func() error { return db.Delete([]byte("gate")) })
			for i, err := range results {
				if failure == "" {
					if err != nil {
						t.Fatalf("call %d failed: %v", i, err)
					}
				} else {
					var op *OpError
					if !errors.As(err, &op) || op.Outcome != Unknown || !errors.Is(err, ErrCommitUncertain) || !errors.Is(err, ErrNoSpace) {
						t.Fatalf("call %d = %v", i, err)
					}
				}
			}
			if failure == "" {
				if selectors.Load() != 2 || syncs.Load() != 2 || renames.Load() != 1 {
					t.Fatalf("got %d selectors, %d DATA syncs and %d renames", selectors.Load(), syncs.Load(), renames.Load())
				}
				if stats := db.Stats(); stats.WriteGroups != 2 || stats.WriteCommits != 4 {
					t.Fatalf("unexpected group counts: %+v", stats)
				}
				if _, err := snap.Get(key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("earlier pin changed: %v", err)
				}
			} else if err := db.Put(key, key); !errors.Is(err, ErrUnhealthy) {
				t.Fatalf("continued after failure: %v", err)
			}
			if err := snap.Close(); err != nil {
				t.Fatal(err)
			}
			_ = db.Close()
			opened, err := Open(db.store.Dir, Options{IndexMode: IndexMemory})
			if err != nil {
				t.Fatal(err)
			}
			defer opened.Close()
			if failure == "selector.write:before" {
				wantValue(t, opened, "gate", string(make([]byte, 128)))
				if _, err := opened.Get(key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("unselected key: %v", err)
				}
			} else {
				wantValue(t, opened, "k", "two")
				if _, err := opened.Get([]byte("gate")); !errors.Is(err, ErrNotFound) {
					t.Fatalf("partial group: %v", err)
				}
			}
		})
	}
}

func TestSingleSyncCapturedBackupAndIndexedReopen(t *testing.T) {
	t.Setenv("TARP_SINGLE_SYNC_MEDIA", "ordered-xattr")
	opts := Options{IndexMode: IndexMemory}
	db := newTestDBWithHooks(t, opts, nil, parkedMaintenance())
	mustPut(t, db, "base", "index")
	if err := db.CheckpointIndex(t.Context()); err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "k", "first")
	mustPut(t, db, "k", "captured")
	backup, err := db.PrepareBackup(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer backup.Close()
	mustPut(t, db, "k", "latest")
	parent := t.TempDir()
	dest, restored := filepath.Join(parent, "copy"), filepath.Join(parent, "restore")
	if err := backup.CopyTo(t.Context(), dest, nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	opened, err := Open(db.store.Dir, Options{IndexMode: IndexBTree, OpenValidation: Indexed})
	if err != nil {
		t.Fatal(err)
	}
	if !opened.store.IndexCheckpointValidated {
		t.Fatal("expected an indexed cut")
	}
	wantValue(t, opened, "k", "latest")
	wantValue(t, opened, "base", "index")
	if err := opened.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TARP_SINGLE_SYNC_MEDIA", "")
	if err := Restore(t.Context(), RestoreRequest{Source: dest, Destination: restored, Limits: opts.RestoreLimits()}); err != nil {
		t.Fatal(err)
	}
	plain, err := Open(restored, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	wantValue(t, plain, "k", "captured")
	wantValue(t, plain, "base", "index")
}

// A subprocess exit loses userspace without simulating power loss. A selector
// already installed in the kernel can be seen before fsync completes.
func TestSingleSyncProcessExit(t *testing.T) {
	t.Setenv("TARP_SINGLE_SYNC_MEDIA", "ordered-xattr")
	for _, point := range []string{"data.write:after", "selector.write:before", "selector.write:after", "data.sync:before", "data.sync:after"} {
		t.Run(point, func(t *testing.T) {
			parent := t.TempDir()
			dir := filepath.Join(parent, "db")
			opts := testOptions()
			opts.IndexMode = IndexMemory
			db, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			mustPut(t, db, "k", "old")
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelper$")
			cmd.Env = append(os.Environ(), "GORACE=atexit_sleep_ms=0", "TARP_CRASH_CHILD=1", "TARP_CRASH_DIR="+parent, "TARP_CRASH_MODE=put", "TARP_CRASH_POINT="+point, "TARP_CRASH_N=1")
			output, err := cmd.CombinedOutput()
			var exited *exec.ExitError
			if !errors.As(err, &exited) || exited.ExitCode() != 91 {
				t.Fatalf("phase %s not reached: %v\n%s", point, err, output)
			}
			want := "new"
			if point == "data.write:after" || point == "selector.write:before" {
				want = "old"
			}
			for range 2 {
				reopened, err := Open(dir, opts)
				if err != nil {
					t.Fatal(err)
				}
				wantValue(t, reopened, "k", want)
				if err := reopened.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

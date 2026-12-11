package tarp_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anaregdesign/tarp"
)

func TestCreateSortedMultiSegmentBackupAndReopen(t *testing.T) {
	ctx := context.Background()
	pool, err := tarp.NewCachePool(tarp.CachePoolOptions{TotalBudgetBytes: 8 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	parent := t.TempDir()
	dir := filepath.Join(parent, "sorted-db")
	const count = 4000
	opts := tarp.Options{
		CachePool:              pool,
		BTreeMemoryBudgetBytes: 2 << 20,
		MaxRecordBytes:         4 << 10,
		TargetSegmentBytes:     64 << 10, // force multiple SnapshotKind DATA segments
	}

	// Reuse mutable key/value buffers in producer to verify CreateSorted copies safely.
	var keyBuf [16]byte
	valBuf := bytes.Repeat([]byte("v"), 120)
	db, err := tarp.CreateSorted(ctx, dir, opts, func(yield func(tarp.Entry, error) bool) {
		for i := range count {
			copy(keyBuf[:4], "key:")
			binary.BigEndian.PutUint64(keyBuf[4:12], uint64(i))
			binary.BigEndian.PutUint32(keyBuf[12:16], uint32(i))
			binary.BigEndian.PutUint64(valBuf[:8], uint64(i))
			if !yield(tarp.Entry{Key: keyBuf[:], Value: valBuf}, nil) {
				return
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}

	if got := db.Stats().LiveKeys; got != count {
		t.Fatalf("LiveKeys = %d, want %d", got, count)
	}
	if rec := db.RecoveryInfo(); rec.Path != tarp.RecoveryCreated || rec.LastUserSequence != count {
		t.Fatalf("unexpected RecoveryInfo on CreateSorted DB: %+v", rec)
	}

	// Verify multiple DATA segments were written and no staging remnants remain.
	parentEntries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	if len(parentEntries) != 1 || parentEntries[0].Name() != "sorted-db" {
		t.Fatalf("unexpected parent entries: %v", parentEntries)
	}
	dbEntries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	dataSegments := 0
	for _, e := range dbEntries {
		if strings.HasPrefix(e.Name(), "DATA-") {
			dataSegments++
		}
	}
	if dataSegments < 4 {
		db.Close()
		t.Fatalf("expected multiple DATA segments, got %d", dataSegments)
	}

	// Verify point reads, range scans, live mutations, and backup verification.
	seen := 0
	for entry, err := range db.ScanRange(ctx, nil, nil) {
		if err != nil {
			t.Fatal(err)
		}
		if binary.BigEndian.Uint64(entry.Key[4:12]) != uint64(seen) ||
			binary.BigEndian.Uint64(entry.Value[:8]) != uint64(seen) {
			t.Fatalf("mismatch at index %d", seen)
		}
		seen++
	}
	if seen != count {
		t.Fatalf("scanned %d entries, want %d", seen, count)
	}

	if err := db.Put([]byte("tail-key"), []byte("tail-val")); err != nil {
		t.Fatal(err)
	}
	backupDir := filepath.Join(t.TempDir(), "backup")
	if err := db.Backup(ctx, backupDir); err != nil {
		t.Fatal(err)
	}
	info, err := tarp.VerifyBackup(ctx, backupDir)
	if err != nil {
		t.Fatalf("VerifyBackup failed: %v", err)
	}
	if info.LiveKeys != count+1 || info.LastUserSequence != count+1 {
		t.Fatalf("unexpected BackupInfo: %+v", info)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	workEntries, err := os.ReadDir(filepath.Join(dir, ".tarp-work"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if len(workEntries) != 0 {
		t.Fatalf(".tarp-work has %d leftover entries after Close: %v", len(workEntries), workEntries)
	}

	// Reopen under both Indexed and Full validation.
	for _, mode := range []tarp.OpenValidation{tarp.Indexed, tarp.Full} {
		reopened, err := tarp.OpenExisting(ctx, dir, tarp.Options{
			CachePool:      pool,
			OpenValidation: mode,
			MaxRecordBytes: 4 << 10,
		})
		if err != nil {
			t.Fatalf("OpenExisting(%v): %v", mode, err)
		}
		got, err := reopened.Get([]byte("tail-key"))
		if err != nil || string(got) != "tail-val" {
			t.Fatalf("OpenExisting(%v) Get tail-key = %q, %v", mode, got, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCreateSortedExceedsMaxStagedApplyEntriesCeiling(t *testing.T) {
	// Verify CreateSorted has no MaxStagedApplyEntries (1 << 20 = 1,048,576) cap.
	const totalEntries = tarp.MaxStagedApplyEntries + 20_000
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "million-plus")

	var keyBuf [8]byte
	var valBuf [4]byte
	db, err := tarp.CreateSorted(ctx, dir, tarp.Options{
		BTreeMemoryBudgetBytes: 8 << 20,
		TargetSegmentBytes:     16 << 20,
	}, func(yield func(tarp.Entry, error) bool) {
		for i := range totalEntries {
			binary.BigEndian.PutUint64(keyBuf[:], uint64(i)+1)
			binary.BigEndian.PutUint32(valBuf[:], uint32(i))
			if !yield(tarp.Entry{Key: keyBuf[:], Value: valBuf[:]}, nil) {
				return
			}
		}
	})
	if err != nil {
		t.Fatalf("CreateSorted(%d entries) failed: %v", totalEntries, err)
	}
	if got := db.Stats().LiveKeys; got != totalEntries {
		db.Close()
		t.Fatalf("LiveKeys = %d, want %d", got, totalEntries)
	}
	for _, probe := range []int{0, totalEntries / 2, totalEntries - 1} {
		binary.BigEndian.PutUint64(keyBuf[:], uint64(probe)+1)
		got, err := db.Get(keyBuf[:])
		if err != nil || len(got) != 4 || binary.BigEndian.Uint32(got) != uint32(probe) {
			db.Close()
			t.Fatalf("probe %d failed: %v, %x", probe, err, got)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := tarp.OpenExisting(ctx, dir, tarp.Options{OpenValidation: tarp.Indexed})
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.Stats().LiveKeys; got != totalEntries {
		reopened.Close()
		t.Fatalf("reopened LiveKeys = %d, want %d", got, totalEntries)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCreateSortedEmptyAndTyped(t *testing.T) {
	ctx := context.Background()
	emptyDir := filepath.Join(t.TempDir(), "empty")
	emptyDB, err := tarp.CreateSorted(ctx, emptyDir, tarp.Options{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := emptyDB.Stats().LiveKeys; got != 0 {
		t.Fatalf("expected 0 keys, got %d", got)
	}
	if err := emptyDB.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := tarp.OpenExisting(ctx, emptyDir, tarp.Options{OpenValidation: tarp.Full})
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	typedDir := filepath.Join(t.TempDir(), "typed")
	tdb, err := tarp.CreateSortedTyped(ctx, typedDir, tarp.Options{}, tarp.StringCodec{}, tarp.StringCodec{},
		func(yield func(tarp.TypedEntry[string, string], error) bool) {
			for _, item := range []tarp.TypedEntry[string, string]{
				{Key: "alpha", Value: "1"},
				{Key: "beta", Value: "2"},
				{Key: "gamma", Value: "3"},
			} {
				if !yield(item, nil) {
					return
				}
			}
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer tdb.Close()
	if v, err := tdb.Get("beta"); err != nil || v != "2" {
		t.Fatalf("typed Get(beta) = %q, %v", v, err)
	}
}

func TestCreateSortedRejectsInvalidInputsAndCleansUpStage(t *testing.T) {
	sentinel := errors.New("producer boom")
	for _, tc := range []struct {
		name    string
		opts    tarp.Options
		produce func(t *testing.T) (context.Context, func(func(tarp.Entry, error) bool))
		wantErr error
	}{
		{
			name: "out_of_order",
			produce: func(*testing.T) (context.Context, func(func(tarp.Entry, error) bool)) {
				return context.Background(), func(yield func(tarp.Entry, error) bool) {
					if yield(tarp.Entry{Key: []byte("b"), Value: []byte("1")}, nil) {
						yield(tarp.Entry{Key: []byte("a"), Value: []byte("2")}, nil)
					}
				}
			},
			wantErr: tarp.ErrInvalidOptions,
		},
		{
			name: "duplicate_key",
			produce: func(*testing.T) (context.Context, func(func(tarp.Entry, error) bool)) {
				return context.Background(), func(yield func(tarp.Entry, error) bool) {
					if yield(tarp.Entry{Key: []byte("dup"), Value: []byte("1")}, nil) {
						yield(tarp.Entry{Key: []byte("dup"), Value: []byte("2")}, nil)
					}
				}
			},
			wantErr: tarp.ErrInvalidOptions,
		},
		{
			name: "empty_key",
			produce: func(*testing.T) (context.Context, func(func(tarp.Entry, error) bool)) {
				return context.Background(), func(yield func(tarp.Entry, error) bool) {
					yield(tarp.Entry{Key: nil, Value: []byte("v")}, nil)
				}
			},
			wantErr: tarp.ErrEmptyKey,
		},
		{
			name: "oversized_record",
			opts: tarp.Options{MaxRecordBytes: 64},
			produce: func(*testing.T) (context.Context, func(func(tarp.Entry, error) bool)) {
				return context.Background(), func(yield func(tarp.Entry, error) bool) {
					yield(tarp.Entry{Key: []byte("k"), Value: make([]byte, 32)}, nil)
				}
			},
			wantErr: tarp.ErrTooLarge,
		},
		{
			name: "producer_error_after_segments",
			opts: tarp.Options{TargetSegmentBytes: 16 << 10},
			produce: func(*testing.T) (context.Context, func(func(tarp.Entry, error) bool)) {
				return context.Background(), func(yield func(tarp.Entry, error) bool) {
					for i := range 400 {
						k := fmt.Appendf(nil, "k%05d", i)
						if !yield(tarp.Entry{Key: k, Value: bytes.Repeat([]byte("x"), 64)}, nil) {
							return
						}
					}
					yield(tarp.Entry{}, sentinel)
				}
			},
			wantErr: sentinel,
		},
		{
			name: "canceled_mid_stream",
			opts: tarp.Options{TargetSegmentBytes: 16 << 10},
			produce: func(t *testing.T) (context.Context, func(func(tarp.Entry, error) bool)) {
				ctx, cancel := context.WithCancel(t.Context())
				return ctx, func(yield func(tarp.Entry, error) bool) {
					for i := range 400 {
						if i == 250 {
							cancel()
						}
						k := fmt.Appendf(nil, "k%05d", i)
						if !yield(tarp.Entry{Key: k, Value: bytes.Repeat([]byte("x"), 64)}, nil) {
							return
						}
					}
				}
			},
			wantErr: context.Canceled,
		},
		{
			name: "index_memory_rejected",
			opts: tarp.Options{IndexMode: tarp.IndexMemory},
			produce: func(*testing.T) (context.Context, func(func(tarp.Entry, error) bool)) {
				return context.Background(), nil
			},
			wantErr: tarp.ErrInvalidOptions,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := t.TempDir()
			dir := filepath.Join(parent, "dest")
			ctx, seq := tc.produce(t)
			db, err := tarp.CreateSorted(ctx, dir, tc.opts, seq)
			if db != nil {
				db.Close()
			}
			var opErr *tarp.OpError
			if !errors.Is(err, tc.wantErr) || !errors.As(err, &opErr) || opErr.Outcome != tarp.NotApplied {
				t.Fatalf("got %v (opErr=%+v), want %v with NotApplied", err, opErr, tc.wantErr)
			}
			entries, readErr := os.ReadDir(parent)
			if readErr != nil || len(entries) != 0 {
				t.Fatalf("failed CreateSorted left files in parent: %v, %v", entries, readErr)
			}
		})
	}

	// Destination collision leaves existing directory untouched with fs.ErrExist & NotApplied.
	existing := t.TempDir()
	marker := filepath.Join(existing, "keep.txt")
	if err := os.WriteFile(marker, []byte("intact"), 0600); err != nil {
		t.Fatal(err)
	}
	db, err := tarp.CreateSorted(context.Background(), existing, tarp.Options{}, nil)
	if db != nil {
		db.Close()
	}
	var opErr *tarp.OpError
	if !errors.Is(err, fs.ErrExist) || !errors.As(err, &opErr) || opErr.Outcome != tarp.NotApplied {
		t.Fatalf("collision returned %v, want fs.ErrExist + NotApplied", err)
	}
	if data, err := os.ReadFile(marker); err != nil || string(data) != "intact" {
		t.Fatalf("existing directory modified: %q, %v", data, err)
	}
}

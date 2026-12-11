package tarp_test

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/anaregdesign/tarp"
)

func TestPreparedBackupSizesAndCopiesOriginalCut(t *testing.T) {
	ctx := t.Context()
	db, err := tarp.Open(t.TempDir(), tarp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	put := func(key, value string) {
		t.Helper()
		if err := db.Put([]byte(key), []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	put("keep", "value at capture")
	put("delete", "still present at capture")
	if err := db.CheckpointIndex(ctx); err != nil {
		t.Fatal(err)
	}
	put("active", "from the active prefix")

	parent := t.TempDir()
	target := filepath.Join(parent, "archive")
	prepareCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	prepared, err := db.PrepareBackup(prepareCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	cancel() // The caller can finish admission with a separate copy context.
	size := prepared.EncodedBytes()
	if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 {
		t.Fatalf("prepare staged destination files: %v, %v", entries, err)
	}

	put("keep", "new value")
	if err := db.Delete([]byte("delete")); err != nil {
		t.Fatal(err)
	}
	put("new", "not in archive")
	if result, err := db.Compact(ctx, tarp.WithKeyOrder()); err != nil || result.PinnedRetiredDataBytes == 0 {
		t.Fatalf("layout change did not retain the captured DATA: %+v, %v", result, err)
	}
	current, err := db.EstimateKeyOrderCompaction(ctx)
	if err != nil || current.Sequence != 6 || current.CheckpointCutoffSequence != 6 {
		t.Fatalf("source did not select the later layout: %+v, %v", current, err)
	}

	want := map[string]string{
		"keep": "value at capture", "delete": "still present at capture", "active": "from the active prefix",
	}
	checkCut := func(snapshot *tarp.Snapshot) {
		t.Helper()
		rows := make(map[string]string)
		for row, err := range snapshot.Scan(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			rows[string(row.Key)] = string(row.Value)
		}
		if snapshot.Sequence() != 3 || !maps.Equal(rows, want) {
			t.Fatalf("wrong cut: sequence %d rows %v", snapshot.Sequence(), rows)
		}
	}
	var borrowed *tarp.Snapshot
	err = prepared.CopyTo(ctx, target, func(snapshot *tarp.Snapshot) error {
		borrowed = snapshot
		if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination published before inspection: %v", err)
		}
		checkCut(snapshot)
		return nil
	})
	if err != nil || borrowed == nil {
		t.Fatalf("copy or inspection failed: %v", err)
	}
	if _, err := borrowed.Get([]byte("keep")); !errors.Is(err, tarp.ErrClosed) {
		t.Fatalf("copy left the borrowed view open: %v", err)
	}
	if err := prepared.CopyTo(ctx, filepath.Join(parent, "again"), nil); !errors.Is(err, tarp.ErrClosed) {
		t.Fatalf("prepared cut is not single-use: %v", err)
	}
	files, err := os.ReadDir(target)
	if err != nil {
		t.Fatal(err)
	}
	var actual uint64
	var dataFiles int
	for _, file := range files {
		st, err := file.Info()
		if err != nil || !st.Mode().IsRegular() {
			t.Fatalf("not an image file: %s, %v", file.Name(), err)
		}
		if strings.HasPrefix(file.Name(), "DATA-") {
			dataFiles++
		}
		actual += uint64(st.Size())
	}
	if size == 0 || size != actual || size != prepared.EncodedBytes() || dataFiles != 2 {
		t.Fatalf("image size %d captured %d across %d DATA files", actual, size, dataFiles)
	}
	info, err := tarp.VerifyBackup(ctx, target)
	if err != nil || info.LastUserSequence != 3 || info.LiveKeys != uint64(len(want)) {
		t.Fatalf("verified backup does not match the capture: %+v, %v", info, err)
	}
	restoreDir := filepath.Join(parent, "restored")
	if err := tarp.Restore(ctx, tarp.RestoreRequest{Source: target, Destination: restoreDir}); err != nil {
		t.Fatal(err)
	}
	restored, err := tarp.OpenExisting(ctx, restoreDir, tarp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	snapshot, err := restored.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	checkCut(snapshot)
	t.Logf("prepared and actual native image: %d bytes in %d files, sequence %d (later source sequence %d)", actual, len(files), info.LastUserSequence, current.Sequence)
}

func TestTypedBackupWithSnapshotWritesSameImageAsBackup(t *testing.T) {
	db, err := tarp.OpenTyped(t.TempDir(), tarp.Options{}, tarp.BytesCodec{}, tarp.Uint16Codec{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("key"), 0x1234); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	plain, withSnapshot := filepath.Join(dir, "plain"), filepath.Join(dir, "with-snapshot")
	ctx := t.Context()
	if err := db.Backup(ctx, plain); err != nil {
		t.Fatal(err)
	}
	var borrowed *tarp.TypedSnapshot[[]byte, uint16]
	err = db.BackupWithSnapshot(ctx, withSnapshot, func(s *tarp.TypedSnapshot[[]byte, uint16]) error {
		borrowed = s
		value, err := s.Get([]byte("key"))
		if value != 0x1234 || err != nil || s.Sequence() != 1 {
			t.Errorf("typed snapshot: value %#x, sequence %d, error %v", value, s.Sequence(), err)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if borrowed == nil {
		t.Fatal("callback did not run")
	}
	if _, err := borrowed.Get([]byte("key")); !errors.Is(err, tarp.ErrClosed) {
		t.Fatalf("typed borrowed snapshot still readable: %v", err)
	}
	if !maps.Equal(inspectInventory(t, plain, ""), inspectInventory(t, withSnapshot, "")) {
		t.Fatal("supplying a snapshot changed the files or bytes in the native image")
	}
}

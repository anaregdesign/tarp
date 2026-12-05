package tarp_test

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/anaregdesign/tarp"
)

func TestBackupWithDestinationLeaseMatchesCapturedFiles(t *testing.T) {
	db := openPublicDB(t, t.TempDir(), tarp.Options{MaxRecordBytes: 128, TargetSegmentBytes: 192})
	for _, key := range []string{"a", "b", "c"} {
		if err := db.Put([]byte(key), bytes.Repeat([]byte(key), 64)); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	destination := filepath.Join(dir, "backup")
	var reserved uint64
	var released bool
	err := db.BackupWithDestinationLease(t.Context(), destination, func(snapshot *tarp.Snapshot) error {
		if reserved == 0 || released {
			t.Fatal("inspection lost the destination reservation")
		}
		if _, err := snapshot.Get([]byte("later")); !errors.Is(err, tarp.ErrNotFound) {
			t.Fatalf("backup changed its captured cut: %v", err)
		}
		return nil
	}, func(_ context.Context, raw syscall.RawConn, imageBytes uint64) (func(), error) {
		var info syscall.Stat_t
		var identityErr error
		if err := raw.Control(func(fd uintptr) { identityErr = syscall.Fstat(int(fd), &info) }); err != nil {
			t.Fatal(err)
		}
		if identityErr != nil || info.Mode&syscall.S_IFMT != syscall.S_IFDIR {
			t.Fatalf("lease did not receive the actual destination directory: %+v/%v", info, identityErr)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 || !entries[0].IsDir() {
			t.Fatalf("private candidate: %v/%v", entries, err)
		}
		before, err := os.ReadDir(filepath.Join(dir, entries[0].Name()))
		if err != nil || len(before) != 0 || reserved != 0 {
			t.Fatalf("lease ran after copying image bytes: %v/%v", before, err)
		}
		reserved = imageBytes
		return func() {
			if released {
				t.Error("lease released twice")
			}
			released = true
			if _, err := os.Stat(destination); err != nil {
				t.Errorf("lease released before publication: %v", err)
			}
		}, db.Put([]byte("later"), []byte("outside the captured cut"))
	})
	if err != nil || !released || reserved == 0 {
		t.Fatalf("backup = %v, reserved=%d, released=%t", err, reserved, released)
	}
	entries, err := os.ReadDir(destination)
	if err != nil {
		t.Fatal(err)
	}
	var actual uint64
	for _, file := range entries {
		info, err := file.Info()
		if err != nil {
			t.Fatal(err)
		}
		actual += uint64(info.Size())
	}
	if len(entries) <= 4 || actual != reserved {
		t.Fatalf("image size = %d across %d files, reserved %d", actual, len(entries), reserved)
	}
	if info, err := tarp.VerifyBackup(t.Context(), destination); err != nil || info.LastUserSequence != 3 {
		t.Fatalf("verified captured image = %+v/%v", info, err)
	}
}

func TestBackupWithDestinationLeaseCleansPrivateImageBeforeRelease(t *testing.T) {
	db := openPublicDB(t, t.TempDir(), tarp.Options{})
	if err := db.Put([]byte("key"), []byte("retained")); err != nil {
		t.Fatal(err)
	}
	denied := errors.New("volume budget refused")
	for _, tc := range []struct {
		name  string
		admit error
		stop  bool
		want  error
	}{
		{name: "admission refusal", admit: denied, want: denied},
		{name: "cancel at acquisition", stop: true, want: context.Canceled},
		{name: "inspection refusal", want: denied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dir := t.TempDir()
			var acquired, inspected, released int
			err := db.BackupWithDestinationLease(ctx, filepath.Join(dir, "backup"), func(*tarp.Snapshot) error {
				inspected++
				return denied
			}, func(context.Context, syscall.RawConn, uint64) (func(), error) {
				acquired++
				if tc.stop {
					cancel()
				}
				return func() {
					released++
					if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
						t.Errorf("lease released before cleanup: %v/%v", entries, err)
					}
				}, tc.admit
			})
			var op *tarp.OpError
			if !errors.Is(err, tc.want) || !errors.As(err, &op) || op.Outcome != tarp.NotApplied || acquired != 1 || released != 1 {
				t.Fatalf("refusal = %v, acquired=%d, released=%d", err, acquired, released)
			}
			if (inspected == 1) != (tc.admit == nil && !tc.stop) {
				t.Fatalf("unexpected inspection calls: %d", inspected)
			}
			if value, err := db.Get([]byte("key")); err != nil || string(value) != "retained" {
				t.Fatalf("destination failure affected source: %q/%v", value, err)
			}
		})
	}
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

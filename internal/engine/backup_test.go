package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/storage"
	"github.com/anaregdesign/tarp/internal/testfixture"
)

func TestBackupCanceledWaitingForWriterSkipsDestinationIO(t *testing.T) {
	var backupIO []string
	fs := &storage.IO{Hook: func(point string) error {
		if strings.HasPrefix(point, "backup.") {
			backupIO = append(backupIO, point)
		}
		return nil
	}}
	db := newTestDBWithHooks(t, testOptions(), fs, &Hooks{CleanerStart: make(chan struct{})})
	mustPut(t, db, "key", "value")
	parent := t.TempDir()
	dest := filepath.Join(parent, "backup")
	cancelMaintenanceWaitingForWriter(t, db, func() bool { return db.backup.Load() != nil }, func(ctx context.Context) error {
		return db.Backup(ctx, dest)
	})
	if len(backupIO) != 0 {
		t.Fatalf("canceled Backup performed I/O: %v", backupIO)
	}
	entries, err := os.ReadDir(parent)
	if err != nil || len(entries) != 0 {
		t.Fatalf("canceled Backup left entries %v: %v", entries, err)
	}
	if err := db.Backup(t.Context(), dest); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyBackup(t.Context(), dest); err != nil {
		t.Fatal(err)
	}
}

func TestPreparedBackupAbandonmentDoesNotStage(t *testing.T) {
	for _, mode := range []string{"explicit close", "canceled copy", "owner close"} {
		t.Run(mode, func(t *testing.T) {
			var backupIO atomic.Int32
			fs := &storage.IO{Hook: func(point string) error {
				if strings.HasPrefix(point, "backup.") {
					backupIO.Add(1)
				}
				return nil
			}}
			db := newTestDBWithHooks(t, testOptions(), fs, parkedMaintenance())
			mustPut(t, db, "key", "value")
			segment := testLoc(t, db, "key").Segment
			parent := t.TempDir()
			destination := filepath.Join(parent, "backup")
			ctx := t.Context()
			backup, err := db.PrepareBackup(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer backup.Close()
			if !segment.HasRetentionPin() || backupIO.Load() != 0 {
				t.Fatal("prepare did not pin the cut without backup I/O")
			}
			if err := db.Backup(ctx, destination); !errors.Is(err, ErrBusy) {
				t.Fatalf("ordinary backup did not honor the prepared slot: %v", err)
			}
			switch mode {
			case "explicit close":
				if err := backup.Close(); err != nil {
					t.Fatal(err)
				}
			case "canceled copy":
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				err := backup.CopyTo(canceled, destination, nil)
				var op *OpError
				if !errors.Is(err, context.Canceled) || !errors.As(err, &op) || op.Outcome != NotApplied {
					t.Fatalf("canceled copy: %v", err)
				}
			case "owner close":
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := backup.CopyTo(ctx, destination, nil); !errors.Is(err, ErrClosed) {
				t.Fatalf("abandoned capture admitted a copy: %v", err)
			}
			entries, err := os.ReadDir(parent)
			if err != nil || len(entries) != 0 || backupIO.Load() != 0 || segment.HasRetentionPin() {
				t.Fatalf("abandoned capture leaked stage, I/O, or pins: %v, %v", entries, err)
			}
			if mode != "owner close" {
				if err := db.Backup(ctx, destination); err != nil {
					t.Fatalf("abandoned capture retained the backup slot: %v", err)
				}
			}
		})
	}
}

func TestPreparedBackupKeepsPinsWhileCopyingDuringClose(t *testing.T) {
	db := newTestDBWithHooks(t, testOptions(), nil, parkedMaintenance())
	mustPut(t, db, "key", "value")
	segment := testLoc(t, db, "key").Segment
	ctx := t.Context()
	backup, err := db.PrepareBackup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer backup.Close()
	inspecting, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	destination := filepath.Join(t.TempDir(), "backup")
	copied := make(chan error, 1)
	go func() {
		copied <- backup.CopyTo(ctx, destination, func(*Snapshot) error {
			close(inspecting)
			<-resume
			return nil
		})
	}()
	select {
	case <-inspecting:
	case err := <-copied:
		t.Fatalf("copy never reached inspection: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("copy did not reach inspection")
	}
	if err := backup.Close(); err != nil {
		t.Fatal(err)
	}
	if err := backup.CopyTo(ctx, destination, nil); !errors.Is(err, ErrBusy) {
		t.Fatalf("second copy admitted while inspecting: %v", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()
	select {
	case <-db.cleaner.done: // DB.Close has started and signaled worker shutdown.
	case <-time.After(5 * time.Second):
		t.Fatal("DB.Close did not start")
	}
	select {
	case err := <-closed:
		t.Fatalf("DB.Close returned before the copy finished: %v", err)
	default:
	}
	if !segment.HasRetentionPin() {
		t.Fatal("Close released the copy's source while inspecting")
	}
	release()
	if err := <-copied; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil || segment.HasRetentionPin() {
		t.Fatalf("Close did not drain and release the captured source: %v", err)
	}
}

func makeRestoreBackup(t *testing.T) string {
	t.Helper()
	db := newTestDB(t, testOptions(), nil)
	mustPut(t, db, "key", "acknowledged")
	source := filepath.Join(t.TempDir(), "backup")
	if err := db.Backup(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	return source
}

func writeFixtureFile(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
}

func checkBackupUnchanged(t *testing.T, source string, before map[string]string) {
	t.Helper()
	entries, err := os.ReadDir(source)
	if err != nil || len(entries) != len(before) || !maps.Equal(directoryBytes(t, source), before) {
		t.Fatalf("Restore changed backup %s: entries=%v err=%v", source, entries, err)
	}
}

func TestRestoreRejectsInconsistentBackupImage(t *testing.T) {
	original := directoryBytes(t, makeRestoreBackup(t))
	for _, damage := range []string{"sequence", "cutoff", "active suffix", "segment identity", "inner signature",
		"missing selected file", "unlisted file", "listed unselected file", "duplicate entry", "repeated record sequence", "file digest"} {
		t.Run(damage, func(t *testing.T) {
			files := maps.Clone(original)
			meta, err := format.DecodeBackup([]byte(files["BACKUP"]))
			if err != nil {
				t.Fatal(err)
			}
			current, err := format.DecodeFrontier([]byte(files["CURRENT"]))
			if err != nil {
				t.Fatal(err)
			}
			active := storage.DataName(current.UUID, current.ActiveID)
			wantLocation := ""
			// Keep the outer hash valid so that Restore must validate the image.
			replaceFile := func(name string, data []byte) {
				t.Helper()
				for i := range meta.Files {
					if meta.Files[i].Name == name {
						files[name] = string(data)
						meta.Files[i].Bytes = int64(len(data))
						meta.Files[i].Digest = sha256.Sum256(data)
						return
					}
				}
				t.Fatalf("fixture does not select %q", name)
			}
			switch damage {
			case "sequence":
				meta.LastUserSequence++
			case "cutoff":
				meta.CheckpointCutoffSequence = meta.LastUserSequence
			case "active suffix":
				replaceFile(active, append([]byte(files[active]), 0))
			case "segment identity":
				data := []byte(files[active])
				copy(data, format.EncodeSegmentHeader(format.SegmentHeader{UUID: current.UUID, ID: current.ActiveID + 1, Kind: format.RawLogKind}))
				replaceFile(active, data)
			case "inner signature":
				data := []byte(files["CURRENT"])
				copy(data[:8], "PREVIOUS")
				replaceFile("CURRENT", data)
			case "missing selected file":
				delete(files, active)
			case "unlisted file":
				files["extra"] = ""
			case "listed unselected file":
				name := storage.DataName(current.UUID, current.ManifestID+100)
				files[name] = ""
				meta.Files = append(meta.Files, format.BackupFile{Name: name, Digest: sha256.Sum256(nil)})
			case "duplicate entry":
				meta.Files = append(meta.Files, meta.Files[0])
			case "repeated record sequence":
				firstEnd := current.ActiveCommittedEndOffset
				data := append([]byte(files[active]), format.EncodeRecord(format.Put, current.LastUserSequence, []byte("next"), nil)...)
				replaceFile(active, data)
				current.LastUserSequence++
				meta.LastUserSequence = current.LastUserSequence
				current.ActiveCommittedEndOffset = int64(len(data))
				replaceFile("CURRENT", format.EncodeFrontier(current))
				wantLocation = fmt.Sprintf("%s: record at offset %d", active, firstEnd)
			case "file digest":
				data := []byte(files[active])
				data[len(data)-1] ^= 1
				files[active] = string(data)
				wantLocation = active
			}
			files["BACKUP"] = string(format.EncodeBackup(meta))
			source, parent := t.TempDir(), t.TempDir()
			for name, data := range files {
				writeFixtureFile(t, filepath.Join(source, name), []byte(data))
			}
			info, err := VerifyBackup(t.Context(), source)
			if !errors.Is(err, ErrCorrupt) || info != (storage.BackupInfo{}) || !strings.Contains(err.Error(), wantLocation) {
				t.Fatalf("VerifyBackup returned %+v, %v; want zero report and corruption at %q", info, err, wantLocation)
			}
			checkBackupUnchanged(t, source, files)
			err = Restore(t.Context(), RestoreRequest{
				Source:      source,
				Destination: filepath.Join(parent, "restored"),
				// Even when target limits are insufficient, verify the entire source first.
				Limits: RestoreLimits{MaxRecordBytes: 49},
			})
			var op *OpError
			if !errors.Is(err, ErrCorrupt) || errors.Is(err, ErrUnsupportedFormat) || !errors.As(err, &op) || op.Outcome != NotApplied ||
				!strings.Contains(err.Error(), wantLocation) {
				t.Fatalf("Restore returned %v, want unapplied corruption", err)
			}
			if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 {
				t.Fatalf("failed Restore left output: %v, %v", entries, err)
			}
			checkBackupUnchanged(t, source, files)
		})
	}
}

func TestRestoreValidatesStagedBytesBeforePublication(t *testing.T) {
	source := makeRestoreBackup(t)
	before := directoryBytes(t, source)
	for _, interrupted := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%t", interrupted), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var damagedFile string
			var synced int
			fs := &storage.IO{
				WriteAt: func(fd *os.File, b []byte, off int64) (int, error) {
					if damagedFile == "" && strings.HasPrefix(filepath.Base(fd.Name()), "DATA-") {
						damagedFile = filepath.Base(fd.Name())
						b = bytes.Clone(b)
						b[len(b)-1] ^= 1
					}
					return fd.WriteAt(b, off)
				},
				Hook: func(point string) error {
					if point == "restore.file.sync:after" {
						synced++
						// Every listed file has been copied, leaving staged validation next.
						if interrupted && synced == len(before)-1 {
							cancel()
						}
					}
					return nil
				},
			}
			parent := t.TempDir()
			req := RestoreRequest{
				Source:      source,
				Destination: filepath.Join(parent, "restored"),
				Limits:      testOptions().RestoreLimits(),
			}
			err := restoreWithIO(ctx, req, fs)
			var op *OpError
			if damagedFile == "" || !errors.As(err, &op) || op.Outcome != NotApplied ||
				errors.Is(err, ErrCorrupt) == interrupted || errors.Is(err, context.Canceled) != interrupted {
				t.Fatalf("damaged=%q canceled=%t, Restore returned %v", damagedFile, interrupted, err)
			}
			if !interrupted && !strings.Contains(err.Error(), fmt.Sprintf("%s: record at offset %d", damagedFile, format.SegmentHeaderBytes)) {
				t.Fatalf("staged corruption lost its location: %v", err)
			}
			if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 {
				t.Fatalf("failed staged validation left output: %v, %v", entries, err)
			}
			checkBackupUnchanged(t, source, before)
		})
	}
}

func TestRestoreReportsPublicationOutcome(t *testing.T) {
	source := makeRestoreBackup(t)
	before := directoryBytes(t, source)
	for _, tc := range []struct {
		point     string
		cause     error
		outcome   Outcome
		published bool
	}{
		{"restore.copy:after", syscall.EDQUOT, NotApplied, false},
		{"restore.file.sync:before", syscall.ENOSPC, NotApplied, false},
		{"restore.lock.sync:before", syscall.EIO, NotApplied, false},
		{"restore.lock.sync:after", syscall.EIO, NotApplied, false},
		{"restore.stage.sync:before", syscall.EIO, NotApplied, false},
		{"restore.stage.sync:after", context.Canceled, NotApplied, false},
		{"restore.rename:before", syscall.EIO, Unknown, false},
		{"restore.rename:after", syscall.EIO, Unknown, true},
		{"restore.rename:after", syscall.EEXIST, Unknown, true},
		{"restore.parent.sync:before", syscall.EIO, Unknown, true},
		{"restore.parent.sync:after", syscall.EIO, Unknown, true},
	} {
		t.Run(tc.point, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			injected := false
			fs := &storage.IO{Hook: func(point string) error {
				if point != tc.point || injected {
					return nil
				}
				injected = true
				if tc.cause == context.Canceled {
					cancel()
					return nil
				}
				return tc.cause
			}}
			parent := t.TempDir()
			dst := filepath.Join(parent, "restored")
			err := restoreWithIO(ctx, RestoreRequest{
				Source:      source,
				Destination: dst,
				Limits:      testOptions().RestoreLimits(),
			}, fs)
			var op *OpError
			if !injected || !errors.As(err, &op) || op.Operation != "restore" || op.Outcome != tc.outcome ||
				!errors.Is(err, tc.cause) || errors.Is(err, ErrCommitUncertain) != (tc.outcome == Unknown) ||
				errors.Is(err, ErrNoSpace) != (tc.cause == syscall.ENOSPC || tc.cause == syscall.EDQUOT) {
				t.Fatalf("Restore returned %v, want %s with %v", err, tc.outcome, tc.cause)
			}
			entries, err := os.ReadDir(parent)
			if err != nil {
				t.Fatal(err)
			}
			if tc.published {
				if len(entries) != 1 || entries[0].Name() != "restored" {
					t.Fatalf("expected only the published destination, got %v", entries)
				}
			} else {
				if len(entries) != 0 {
					t.Fatalf("unpublished Restore left output: %v", entries)
				}
				if err := Restore(t.Context(), RestoreRequest{
					Source:      source,
					Destination: dst,
					Limits:      testOptions().RestoreLimits(),
				}); err != nil {
					t.Fatalf("restore retry: %v", err)
				}
			}
			if value, err := InspectKey(t.Context(), dst, []byte("key")); string(value) != "acknowledged" || err != nil {
				t.Fatalf("inspection of published restore: %q, %v", value, err)
			}
			restored, err := Open(dst, testOptions())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := restored.Close(); err != nil {
					t.Error(err)
				}
			})
			wantValue(t, restored, "key", "acknowledged")
			checkBackupUnchanged(t, source, before)
		})
	}
}

func TestBackupBatchesRecordsAcrossBlockBoundaries(t *testing.T) {
	var reads, writes int
	var copied int64
	fs := &storage.IO{Hook: func(point string) error {
		if point == "backup.read:after" {
			reads++
		}
		return nil
	},
		Wrote: func(point string, n int) {
			if point == "backup.copy" {
				writes++
				copied += int64(n)
			}
		}}
	engineHooks := &Hooks{CleanerStart: make(chan struct{})}
	db := newTestDBWithHooks(t, Options{}, fs, engineHooks)
	// This file crosses multiple buffer boundaries inside headers, keys and
	// values. Its physical tail may grow while Backup reads its captured prefix.
	keys := [][]byte{[]byte("first"), bytes.Repeat([]byte("k"), 33<<10), []byte("last")}
	values := [][]byte{bytes.Repeat([]byte("a"), (32<<10)-len(keys[0])-format.RecordHeaderBytes-8),
		bytes.Repeat([]byte("b"), 65<<10), []byte("last value")}
	for i, k := range keys {
		if err := db.Put(k, values[i]); err != nil {
			t.Fatal(err)
		}
	}
	end := db.store.Current.ActiveCommittedEndOffset
	seq := db.store.Current.LastUserSequence
	// An uncommitted active-file suffix is outside the permitted read window.
	file := testLoc(t, db, "last").Segment.Path
	fd, err := os.OpenFile(file, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fd.WriteAt(bytes.Repeat([]byte("tail"), 9000), end); err != nil {
		t.Fatal(err)
	}
	if err := fd.Close(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Truncate(file, end); err != nil {
			t.Error(err)
		}
	})
	target := filepath.Join(t.TempDir(), "backup")
	if err := db.Backup(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	if copied != end || reads == 0 || reads != writes-1 || reads >= 10 {
		t.Fatalf("captured end %d, copied %d with %d payload reads and %d writes", end, copied, reads, writes)
	}
	restored := filepath.Join(t.TempDir(), "restored")
	if err := Restore(t.Context(), RestoreRequest{Source: target, Destination: restored}); err != nil {
		t.Fatal(err)
	}
	clone, err := Open(restored, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer clone.Close()
	if clone.store.Current.LastUserSequence != seq {
		t.Fatalf("restored sequence %d, want %d", clone.store.Current.LastUserSequence, seq)
	}
	for i, k := range keys {
		v, err := clone.Get(k)
		if err != nil || !bytes.Equal(v, values[i]) {
			t.Fatalf("restored value %d mismatch: %v", i, err)
		}
	}
}

func TestBackupPayloadWriteFailureLeavesSourceHealthy(t *testing.T) {
	writes := 0
	db := newTestDB(t, Options{}, &storage.IO{Hook: func(point string) error {
		if point == "backup.copy:before" {
			writes++
			if writes == 2 { // The segment header has reached the staging file.
				return syscall.ENOSPC
			}
		}
		return nil
	}})
	mustPut(t, db, "key", "value")
	target := filepath.Join(t.TempDir(), "backup")
	if err := db.Backup(t.Context(), target); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("payload write returned %v", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("backup publication after failed payload write: %v", err)
	}
	mustPut(t, db, "key", "new")
}

func TestBackupRejectsCorruptionInFinalBlock(t *testing.T) {
	db := newTestDB(t, Options{}, nil)
	mustPut(t, db, "multi-block", strings.Repeat("v", 80<<10))
	segment := testLoc(t, db, "multi-block").Segment
	fd, err := os.OpenFile(segment.Path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = fd.WriteAt([]byte("!"), db.store.Current.ActiveCommittedEndOffset-1)
	if err := errors.Join(err, fd.Close()); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "backup")
	if err := db.Backup(t.Context(), target); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupted final block returned %v", err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("backup publication after checksum failure: %v", err)
	}
	if _, err := db.Get([]byte("multi-block")); !errors.Is(err, ErrUnhealthy) {
		t.Fatalf("expected unhealthy source after checksum failure, got %v", err)
	}
}

func TestDestinationCreatedDuringPublicationIsNotApplied(t *testing.T) {
	source := makeRestoreBackup(t)
	for _, name := range []string{"backup", "restore"} {
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			target := filepath.Join(parent, "target")
			fs := &storage.IO{Hook: func(point string) error {
				if point != name+".rename:before" {
					return nil
				}
				// A second publisher wins after the initial destination check.
				if err := os.Mkdir(target, 0700); err != nil {
					return err
				}
				return os.WriteFile(filepath.Join(target, "winner"), []byte("original"), 0600)
			}}
			var err error
			if name == "backup" {
				db := newTestDB(t, testOptions(), fs)
				mustPut(t, db, "key", "value")
				err = db.Backup(t.Context(), target)
				wantValue(t, db, "key", "value")
			} else {
				err = restoreWithIO(t.Context(), RestoreRequest{Source: source, Destination: target}, fs)
				if _, verifyErr := VerifyBackup(t.Context(), source); verifyErr != nil {
					t.Fatal(verifyErr)
				}
			}
			var op *OpError
			var link *os.LinkError
			if !errors.As(err, &op) || op.Operation != name || op.Phase != name+".rename" || op.Outcome != NotApplied ||
				!errors.Is(err, os.ErrExist) || !errors.As(err, &link) || errors.Is(err, ErrCommitUncertain) {
				t.Fatalf("destination collision: %v", err)
			}
			if got := directoryBytes(t, target); !maps.Equal(got, map[string]string{"winner": "original"}) {
				t.Fatalf("competing destination changed: %v", got)
			}
			entries, err := os.ReadDir(parent)
			if err != nil || len(entries) != 1 || entries[0].Name() != "target" {
				t.Fatalf("publication left unexpected output: %v, %v", entries, err)
			}
		})
	}
}

func TestConcurrentPublishersNeverReplace(t *testing.T) {
	a := newTestDB(t, testOptions(), nil)
	b := newTestDB(t, testOptions(), nil)
	mustPut(t, a, "k", "a")
	mustPut(t, b, "k", "b")
	target := filepath.Join(t.TempDir(), "backup")
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for _, db := range []*DB{a, b} {
		wg.Go(func() {
			<-start
			results <- db.Backup(context.Background(), target)
		})
	}
	close(start)
	wg.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
			continue
		}
		var op *OpError
		if !errors.Is(err, os.ErrExist) || !errors.As(err, &op) || op.Outcome != NotApplied || errors.Is(err, ErrCommitUncertain) {
			t.Fatalf("losing publisher: %v", err)
		}
	}
	if success != 1 {
		t.Fatalf("publish successes: %d", success)
	}
	if err := Restore(context.Background(), RestoreRequest{
		Source:      target,
		Destination: filepath.Join(t.TempDir(), "restore"),
		Limits:      testOptions().RestoreLimits(),
	}); err != nil {
		t.Fatal(err)
	}
}

func TestMixedStoreCheckpointAndBackup(t *testing.T) {
	if _, err := Open(testfixture.WriteMixedStore(t, 7), Options{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("redundant Delete beyond pruning boundary: %v", err)
	}
	dir := testfixture.WriteMixedStore(t, 8)
	db, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	backup := filepath.Join(t.TempDir(), "backup")
	if err := db.Backup(context.Background(), backup); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "restore")
	if err := Restore(context.Background(), RestoreRequest{Source: backup, Destination: target}); err != nil {
		t.Fatal(err)
	}
	restored, err := Open(target, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { restored.Close() })
	for _, image := range []*DB{db, restored} {
		if _, err := image.Compact(context.Background()); err != nil {
			t.Fatal(err)
		}
		for key, value := range map[string]string{"checkpoint": "kept", "tail": "new", "empty": ""} {
			b, err := image.Get([]byte(key))
			if err != nil || !bytes.Equal(b, []byte(value)) {
				t.Fatalf("Get(%q) = %q, %v", key, b, err)
			}
		}
		for _, key := range []string{"pruned-snapshot-key", "pruned-put"} {
			if _, err := image.Get([]byte(key)); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Get(%q): %v", key, err)
			}
		}
		mustPut(t, image, "next", "write")
		image.writer.Lock()
		seq, cutoff, prune := image.store.Current.LastUserSequence, image.store.Catalog.CheckpointCutoffSequence, image.store.Catalog.PrunedThroughSequence
		image.writer.Unlock()
		if seq != 10 || cutoff != 9 || prune != cutoff {
			t.Fatalf("checkpoint sequence/cutoff/pruning %d/%d/%d", seq, cutoff, prune)
		}
	}
}

func TestBackupPinsPointInTimeAcrossWritesAndCompaction(t *testing.T) {
	var armed atomic.Bool
	started, release := make(chan struct{}), make(chan struct{})
	fs := &storage.IO{Hook: func(p string) error {
		if p == "backup.copy:before" && armed.CompareAndSwap(true, false) {
			close(started)
			<-release
		}
		return nil
	}}
	db := newTestDB(t, testOptions(), fs)
	mustPut(t, db, "a", "old")
	mustPut(t, db, "d", "keep-in-backup")
	target := filepath.Join(t.TempDir(), "backup")
	pinnedFile := testLoc(t, db, "a").Segment
	armed.Store(true)
	done := make(chan error, 1)
	go func() { done <- db.Backup(context.Background(), target) }()
	<-started
	if err := db.Backup(context.Background(), filepath.Join(t.TempDir(), "other")); !errors.Is(err, ErrBusy) {
		t.Fatalf("second backup: %v", err)
	}
	mustPut(t, db, "a", "new")
	if err := db.Delete([]byte("d")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		mustPut(t, db, fmt.Sprint(i), "tail")
	}
	result, err := db.Compact(context.Background())
	if err != nil || result.PinnedRetiredDataBytes == 0 {
		t.Fatalf("pinned compaction: %+v %v", result, err)
	}
	wantValue(t, db, "a", "new")
	beforeRelease := db.AutoCompactionStatus().UnlinkedBytes
	if _, err := os.Stat(pinnedFile.Path); err != nil {
		t.Fatalf("pinned source disappeared: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// Backup release wakes the default worker even on an otherwise idle DB.
	waitForUnlink(t, db, pinnedFile.Path)
	restored := filepath.Join(t.TempDir(), "restored")
	if err := Restore(context.Background(), RestoreRequest{
		Source:      target,
		Destination: restored,
		Limits:      testOptions().RestoreLimits(),
	}); err != nil {
		t.Fatal(err)
	}
	image, err := Open(restored, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	wantValue(t, image, "a", "old")
	wantValue(t, image, "d", "keep-in-backup")
	if _, err := image.Get([]byte("0")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("backup included later tail: %v", err)
	}
	mustPut(t, image, "restored-write", "ok")
	if err := image.Close(); err != nil {
		t.Fatal(err)
	}
	result, err = db.Compact(context.Background())
	status := db.AutoCompactionStatus()
	if err != nil || result.PinnedRetiredDataBytes != 0 || status.UnlinkedBytes-beforeRelease < uint64(pinnedFile.Size.Load()) {
		t.Fatalf("deferred cleanup: manual %+v automatic %+v error %v", result, status, err)
	}
}

func TestBackupWithSnapshotMatchesRestoredCutWhileWritersProceed(t *testing.T) {
	copyStarted, resumeCopy := make(chan struct{}), make(chan struct{})
	readStarted, resumeRead := make(chan struct{}), make(chan struct{})
	releaseCopy := sync.OnceFunc(func() { close(resumeCopy) })
	releaseRead := sync.OnceFunc(func() { close(resumeRead) })
	var armed atomic.Bool
	fs := &storage.IO{Hook: func(point string) error {
		if point == "backup.copy:before" && armed.CompareAndSwap(true, false) {
			close(copyStarted)
			<-resumeCopy
		}
		return nil
	}}
	db := newTestDB(t, testOptions(), fs)
	defer releaseCopy()
	defer releaseRead()
	mustPut(t, db, "a", "old")
	mustPut(t, db, "d", "present at capture")
	target := filepath.Join(t.TempDir(), "backup")
	pinned := testLoc(t, db, "a").Segment
	var snapshot *Snapshot
	var digest [sha256.Size]byte
	var sequence uint64
	armed.Store(true)
	done := make(chan error, 1)
	go func() {
		done <- db.BackupWithSnapshot(t.Context(), target, func(s *Snapshot) error {
			snapshot = s
			close(readStarted)
			<-resumeRead
			value, err := s.Get([]byte("a"))
			if err != nil || string(value) != "old" {
				return fmt.Errorf("captured value %q, error %v", value, err)
			}
			sequence = s.Sequence()
			digest, err = backupRangeDigest(s, t.Context())
			return err
		})
	}()
	waitForPhase := func(phase <-chan struct{}) {
		t.Helper()
		select {
		case <-phase:
		case err := <-done:
			t.Fatalf("backup ended before phase: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("backup did not reach phase")
		}
	}
	writeWhileBlocked := func(write func() error) {
		t.Helper()
		written := make(chan error, 1)
		go func() { written <- write() }()
		select {
		case err := <-written:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("writer blocked while backup was outside capture")
		}
	}
	waitForPhase(copyStarted)
	writeWhileBlocked(func() error { return db.Put([]byte("a"), []byte("new")) })
	releaseCopy()
	waitForPhase(readStarted)
	writeWhileBlocked(func() error { return db.Delete([]byte("d")) })
	for i := range 8 {
		mustPut(t, db, fmt.Sprint(i), "tail")
	}
	if result, err := db.Compact(t.Context()); err != nil || result.PinnedRetiredDataBytes == 0 {
		t.Fatalf("compaction during snapshot callback: %+v, %v", result, err)
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("backup published before callback finished: %v", err)
	}
	releaseRead()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := snapshot.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("borrowed snapshot still readable: %v", err)
	}
	waitForUnlink(t, db, pinned.Path)
	info, err := VerifyBackup(t.Context(), target)
	if err != nil || sequence != 2 || info.LastUserSequence != sequence || info.LiveKeys != 2 {
		t.Fatalf("snapshot sequence %d, backup %+v, %v", sequence, info, err)
	}
	restored := filepath.Join(t.TempDir(), "restored")
	if err := Restore(t.Context(), RestoreRequest{Source: target, Destination: restored}); err != nil {
		t.Fatal(err)
	}
	copyDB, err := Open(restored, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer copyDB.Close()
	copySnapshot, err := copyDB.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer copySnapshot.Close()
	copyDigest, err := backupRangeDigest(copySnapshot, t.Context())
	if err != nil || copyDigest != digest || copySnapshot.Sequence() != sequence {
		t.Fatalf("restored sequence %d, digest %x, error %v; captured sequence %d, digest %x", copySnapshot.Sequence(), copyDigest, err, sequence, digest)
	}
	wantValue(t, copyDB, "a", "old")
	wantValue(t, copyDB, "d", "present at capture")
	wantValue(t, db, "a", "new")
}

func backupRangeDigest(snapshot *Snapshot, ctx context.Context) ([sha256.Size]byte, error) {
	h := sha256.New()
	var lengths [16]byte
	for row, err := range snapshot.ScanRange(ctx, []byte("a"), []byte("e"), false) {
		if err != nil {
			return [sha256.Size]byte{}, err
		}
		binary.BigEndian.PutUint64(lengths[:8], uint64(len(row.Key)))
		binary.BigEndian.PutUint64(lengths[8:], uint64(len(row.Value)))
		h.Write(lengths[:])
		h.Write(row.Key)
		h.Write(row.Value)
	}
	return [sha256.Size]byte(h.Sum(nil)), nil
}

func TestBackupWithSnapshotClosesBorrowedViewOnFailure(t *testing.T) {
	testBackupClosesBorrowedViewOnFailure(t, (*DB).BackupWithSnapshot)
}

func TestPreparedBackupClosesBorrowedViewOnFailure(t *testing.T) {
	testBackupClosesBorrowedViewOnFailure(t, func(db *DB, ctx context.Context, dest string, inspect func(*Snapshot) error) error {
		backup, err := db.PrepareBackup(ctx)
		if err != nil {
			return err
		}
		defer backup.Close()
		return backup.CopyTo(ctx, dest, inspect)
	})
}

func testBackupClosesBorrowedViewOnFailure(t *testing.T, run func(*DB, context.Context, string, func(*Snapshot) error) error) {
	t.Helper()
	for _, tc := range []struct {
		name          string
		hook          string
		callbackCalls int
		want          error
		published     bool
	}{
		{name: "existing destination", want: os.ErrExist},
		{name: "copy", hook: "backup.copy:before", want: syscall.EIO},
		{name: "missing required key", callbackCalls: 1, want: ErrNotFound},
		{name: "cancel", callbackCalls: 1, want: context.Canceled},
		{name: "uncertain", hook: "backup.rename:after", callbackCalls: 1, want: ErrCommitUncertain, published: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDBWithHooks(t, testOptions(), &storage.IO{Hook: func(point string) error {
				if point == tc.hook {
					return syscall.EIO
				}
				return nil
			}}, parkedMaintenance())
			mustPut(t, db, "a", "old")
			segment := testLoc(t, db, "a").Segment
			parent := t.TempDir()
			dest := filepath.Join(parent, "backup")
			if tc.want == os.ErrExist {
				if err := os.Mkdir(dest, 0700); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var snapshot *Snapshot
			var calls int
			err := run(db, ctx, dest, func(s *Snapshot) error {
				snapshot = s
				calls++
				switch tc.want {
				case ErrNotFound:
					_, err := s.Get([]byte("required"))
					return err
				case context.Canceled:
					cancel()
				}
				return nil
			})
			outcome := NotApplied
			if tc.published {
				outcome = Unknown
			}
			var op *OpError
			if !errors.Is(err, tc.want) || !errors.As(err, &op) || op.Outcome != outcome || calls != tc.callbackCalls {
				t.Fatalf("backup error %v, inspect called %d times", err, calls)
			}
			if snapshot != nil {
				if _, err := snapshot.Get([]byte("a")); !errors.Is(err, ErrClosed) {
					t.Fatalf("borrowed snapshot still readable: %v", err)
				}
			}
			if segment.HasRetentionPin() {
				t.Fatal("failed backup leaked a retention pin")
			}
			entries, listErr := os.ReadDir(parent)
			wantEntries := 0
			if tc.published || tc.want == os.ErrExist {
				wantEntries = 1
			}
			if listErr != nil || len(entries) != wantEntries || len(entries) > 0 && entries[0].Name() != "backup" {
				t.Fatalf("destination parent contents %v, %v", entries, listErr)
			}
			if tc.published {
				if _, err := VerifyBackup(t.Context(), dest); err != nil {
					t.Fatal(err)
				}
			}
			wantValue(t, db, "a", "old")
		})
	}
}

func TestBackupWithSnapshotRejectsCRCValidActiveDataSubstitution(t *testing.T) {
	db := newTestDBWithHooks(t, testOptions(), nil, parkedMaintenance())
	mustPut(t, db, "a", "old")
	loc := testLoc(t, db, "a")
	if loc.Segment.ID != db.store.Current.ActiveID {
		t.Fatal("test requires an active DATA record")
	}
	fd, err := os.OpenFile(loc.Segment.Path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = fd.WriteAt(format.EncodeRecord(format.Put, loc.Sequence, []byte("a"), []byte("new")), loc.RecordOffset)
	if err := errors.Join(err, fd.Close()); err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	called := false
	err = db.BackupWithSnapshot(t.Context(), filepath.Join(parent, "backup"), func(*Snapshot) error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrCorrupt) || called {
		t.Fatalf("accepted substituted active DATA: callback %v, error %v", called, err)
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrUnhealthy) {
		t.Fatalf("active DATA mismatch did not fail-stop database: %v", err)
	}
	if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 {
		t.Fatalf("failed copy left entries: %v, %v", entries, err)
	}
}

func TestBackupDestinationFailuresDoNotPoisonSource(t *testing.T) {
	for _, point := range []string{"backup.copy:before", "backup.file.sync:before", "backup.rename:after", "backup.parent.sync:before"} {
		t.Run(point, func(t *testing.T) {
			cause := syscall.EIO
			if point == "backup.rename:after" {
				cause = syscall.EEXIST // The rename itself succeeded.
			}
			var armed atomic.Bool
			db := newTestDB(t, testOptions(), &storage.IO{Hook: func(p string) error {
				if p == point && armed.CompareAndSwap(true, false) {
					return cause
				}
				return nil
			}})
			mustPut(t, db, "a", "v")
			target := filepath.Join(t.TempDir(), "backup")
			armed.Store(true)
			err := db.Backup(context.Background(), target)
			if !errors.Is(err, cause) {
				t.Fatal(err)
			}
			uncertain := point == "backup.rename:after" || point == "backup.parent.sync:before"
			if errors.Is(err, ErrCommitUncertain) != uncertain {
				t.Fatalf("publication outcome: %v", err)
			}
			wantValue(t, db, "a", "v")
			mustPut(t, db, "a", "still-healthy")
			if uncertain {
				if err := Restore(context.Background(), RestoreRequest{
					Source:      target,
					Destination: filepath.Join(t.TempDir(), "restored"),
					Limits:      testOptions().RestoreLimits(),
				}); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestRestoreValidationAndNoReplace(t *testing.T) {
	db := newTestDB(t, testOptions(), nil)
	mustPut(t, db, "a", strings.Repeat("v", 50))
	backup := filepath.Join(t.TempDir(), "backup")
	if err := db.Backup(context.Background(), backup); err != nil {
		t.Fatal(err)
	}
	if err := db.Backup(context.Background(), backup); !errors.Is(err, os.ErrExist) {
		t.Fatalf("backup replacement: %v", err)
	}
	if err := db.Backup(context.Background(), filepath.Join(db.store.Dir, "nested")); err == nil {
		t.Fatal("accepted nested backup")
	}
	destination := t.TempDir()
	before := directoryBytes(t, backup)
	if err := Restore(context.Background(), RestoreRequest{
		Source:      backup,
		Destination: destination,
		Limits:      testOptions().RestoreLimits(),
	}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("restored over empty existing directory: %v", err)
	}
	opts := testOptions()
	opts.MaxRecordBytes = 50
	if err := Restore(context.Background(), RestoreRequest{
		Source:      backup,
		Destination: filepath.Join(t.TempDir(), "small"),
		Limits:      opts.RestoreLimits(),
	}); !errors.Is(err, ErrIncompatibleOptions) {
		t.Fatalf("restore smaller record limit: %v", err)
	}
	if !reflect.DeepEqual(before, directoryBytes(t, backup)) {
		t.Fatal("restore changed backup")
	}
	for name := range before {
		if strings.HasPrefix(name, "DATA-") {
			path := filepath.Join(backup, name)
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			b[len(b)-1] ^= 0xff
			if err := os.WriteFile(path, b, 0600); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if err := Restore(context.Background(), RestoreRequest{
		Source:      backup,
		Destination: filepath.Join(t.TempDir(), "corrupt"),
		Limits:      testOptions().RestoreLimits(),
	}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("restore accepted corruption: %v", err)
	}
}

func TestVerifyBackupWithScratchMatchesReadOnlyAndRejectsSourceAlias(t *testing.T) {
	source := makeRestoreBackup(t)
	before := directoryBytes(t, source)
	want, err := VerifyBackup(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	scratch := t.TempDir()
	got, err := VerifyBackupWithScratch(t.Context(), source, scratch)
	if err != nil || got != want {
		t.Fatalf("scratch report %+v, %v; want %+v", got, err, want)
	}
	names, err := os.ReadDir(scratch)
	if err != nil || len(names) != 0 {
		t.Fatalf("scratch after return: %v %v", names, err)
	}
	alias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(source, alias); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyBackupWithScratch(t.Context(), source, alias); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("scratch alias: %v", err)
	}
	checkBackupUnchanged(t, source, before)
}

func TestBackupRepairsMultipleSealedFilesAndRetainsOriginalCut(t *testing.T) {
	var db *DB
	var inject atomic.Bool
	fs := &storage.IO{Hook: func(point string) error {
		if point == "backup.read:after" && inject.CompareAndSwap(true, false) {
			return db.Put([]byte("later"), []byte("excluded"))
		}
		return nil
	}}
	db = newTestDBWithHooks(t, Options{}, fs, parkedMaintenance())
	mustPut(t, db, "a", "first")
	damageProtectedTail(t, db)
	mustPut(t, db, "b", "second")
	second := damageProtectedTail(t, db)
	prepared, err := db.PrepareBackup(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	inject.Store(true)
	dir := t.TempDir()
	backup := filepath.Join(dir, "backup")
	inspected := 0
	if err := prepared.CopyTo(t.Context(), backup, func(s *Snapshot) error {
		inspected++
		if s.Sequence() != second.LastSequence {
			return fmt.Errorf("inspection after repair saw sequence %d; want %d", s.Sequence(), second.LastSequence)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	info, err := VerifyBackup(t.Context(), backup)
	if err != nil || info.LastUserSequence != second.LastSequence || info.LiveKeys != 2 || inspected != 1 {
		t.Fatalf("backup after repair: %+v, %v, inspection calls %d", info, err, inspected)
	}
	files, err := os.ReadDir(backup)
	if err != nil {
		t.Fatal(err)
	}
	var actualBytes uint64
	for _, file := range files {
		st, err := file.Info()
		if err != nil {
			t.Fatal(err)
		}
		actualBytes += uint64(st.Size())
	}
	if actualBytes != prepared.EncodedBytes() {
		t.Fatalf("repair retries changed the encoded size: %d != %d", actualBytes, prepared.EncodedBytes())
	}
	if names, err := os.ReadDir(dir); err != nil || len(names) != 1 {
		t.Fatalf("discarded staging directories remain: %v, %v", names, err)
	}
	wantValue(t, db, "later", "excluded")
}

func TestBackupDoesNotRepairSealedDataForDestinationFault(t *testing.T) {
	var verifies atomic.Int32
	fs := &storage.IO{Hook: func(p string) error {
		switch p {
		case "data-repair.verify:before":
			verifies.Add(1)
		case "backup.copy:before":
			return syscall.EIO
		}
		return nil
	}}
	db := newTestDBWithHooks(t, Options{}, fs, parkedMaintenance())
	mustPut(t, db, "protected", "value")
	if err := db.ProtectParity(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Backup(t.Context(), filepath.Join(t.TempDir(), "backup")); !errors.Is(err, syscall.EIO) || db.health() != nil || verifies.Load() != 0 {
		t.Fatalf("destination fault %v, health %v, DATA verifications %d", err, db.health(), verifies.Load())
	}
}

func TestBackupSourceRepairUncertaintyPreservesDestinationAndForcesReopen(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ioHooks := &storage.IO{Hook: func(p string) error {
		if p == "data-repair.rename:after" {
			cancel()
			return context.Canceled
		}
		return nil
	}}
	dir := t.TempDir()
	db, err := OpenWithHooks(dir, Options{}, ioHooks, parkedMaintenance())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mustPut(t, db, "key", "original")
	damageProtectedTail(t, db)
	dest := filepath.Join(t.TempDir(), "backup")
	err = db.Backup(ctx, dest)
	var op *OpError
	if !errors.As(err, &op) || op.Operation != "backup" || op.Outcome != NotApplied ||
		!errors.Is(err, ErrCommitUncertain) || !errors.Is(err, context.Canceled) {
		t.Fatalf("uncertain source replacement and unpublished backup: %v", err)
	}
	if _, statErr := os.Stat(dest); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("incomplete backup published: %v", statErr)
	}
	if _, err := db.Get([]byte("key")); !errors.Is(err, ErrUnhealthy) || !errors.Is(err, ErrCommitUncertain) {
		t.Fatalf("health after uncertain source repair: %v", err)
	}
	if err := db.Close(); !errors.Is(err, ErrCommitUncertain) {
		t.Fatalf("close: %v", err)
	}
	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	wantValue(t, reopened, "key", "original")
}

func TestBackupRepairsCapturedActivePrefixAfterConcurrentSeal(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	var once sync.Once
	fs := &storage.IO{Hook: func(p string) error {
		if p == "backup.metadata.write:before" {
			once.Do(func() { close(entered); <-resume })
		}
		return nil
	}}
	db := newTestDBWithHooks(t, Options{}, fs, parkedMaintenance())
	mustPut(t, db, "first", "original")
	before := db.store.Current
	segment := db.store.Segments[before.ActiveID]
	dest := filepath.Join(t.TempDir(), "backup")
	done := make(chan error, 1)
	go func() { done <- db.Backup(t.Context(), dest) }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("backup failed before capture: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("backup did not capture active file")
	}
	mustPut(t, db, "later", "appended")
	if err := db.ProtectParity(t.Context()); err != nil {
		t.Fatal(err)
	}
	fd, err := os.OpenFile(segment.Path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = fd.WriteAt([]byte("!"), before.ActiveCommittedEndOffset-1)
	if err := errors.Join(err, fd.Close()); err != nil {
		t.Fatal(err)
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	info, err := VerifyBackup(t.Context(), dest)
	if err != nil || info.LastUserSequence != before.LastUserSequence || info.LiveKeys != 1 {
		t.Fatalf("backup did not preserve captured prefix: %+v, %v", info, err)
	}
	wantValue(t, db, "first", "original")
	wantValue(t, db, "later", "appended")
}

package engine

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/platform"
	"github.com/anaregdesign/tarp/internal/storage"
)

const (
	reservedWriteTarget = 8192
	reservedWriteSlots  = 2
	reservedWriteBytes  = 388
)

func reservedWriteFixture(t *testing.T) (string, Options) {
	t.Helper()
	dir := t.TempDir()
	opts := Options{
		BTreeMemoryBudgetBytes: 1 << 20, ValueCacheBudgetBytes: 1 << 20,
		MaxRecordBytes: reservedWriteTarget - format.SegmentHeaderBytes, TargetSegmentBytes: reservedWriteTarget,
		RecoveryCapacity: storage.RecoveryCapacity{MaxUserSequence: 32, MaxKeyBytes: 64},
	}
	length, err := opts.RecoveryCapacity.ArenaBytes()
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, ".tarp-recovery"), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(bytes.Repeat([]byte{0xa5}, int(length))); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		t.Fatal(err)
	}
	verifyErr := platform.VerifyInitializedFile(t.Context(), f, length)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if errors.Is(verifyErr, platform.ErrUnsupported) {
		t.Skipf("requires private 4 KiB ext4: %v", verifyErr)
	}
	if verifyErr != nil {
		t.Fatal(verifyErr)
	}
	db, err := OpenWithIO(dir, opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	mustPut(t, db, "replace", "original")
	mustPut(t, db, "remove", "kept by pin")
	if err := db.CheckpointIndex(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ProvisionPublicationReserve(t.Context(), dir, opts, storage.PublicationReserve{
		Batches: reservedWriteSlots, BatchBytes: reservedWriteBytes,
	}); err != nil {
		t.Fatal(err)
	}
	return dir, opts
}

func openReservedWriteFixture(t *testing.T, dir string, opts Options, fs *storage.IO) *DB {
	t.Helper()
	db, err := OpenWithIO(dir, opts, fs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if info := db.RecoveryInfo(); info.Path != RecoveryFullReplay || info.Reason != RecoveryProtectedReplay {
		t.Fatalf("unexpected recovery: %+v", info)
	}
	return db
}

func TestReservedOrdinaryWritesRollAndKeepPinnedCut(t *testing.T) {
	dir, opts := reservedWriteFixture(t)
	db := openReservedWriteFixture(t, dir, opts, nil)
	pin, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pin.Close() })
	before := db.store.Current
	sealed := db.store.CatalogEntries().Len()
	if before.ActiveCommittedEndOffset != format.SegmentHeaderBytes {
		t.Fatal("expected header-only prior active")
	}
	large := bytes.Repeat([]byte("r"), 5000)
	mutations := []MixedOp{
		{Key: []byte("replace"), Value: large},
		{Key: []byte("insert"), Value: []byte("new")},
		{Key: []byte("remove"), Delete: true},
	}
	if err := db.ApplyMixed(len(mutations), func(i int) MixedOp { return mutations[i] }); err != nil {
		t.Fatal(err)
	}
	first := db.store.Current
	if first.ActiveID == before.ActiveID || first.LastUserSequence != before.LastUserSequence+3 ||
		first.PublicationGeneration != before.PublicationGeneration+1 || first.Reserve.DataEnd != reservedWriteTarget ||
		first.Reserve.Remaining != reservedWriteSlots || db.store.CatalogEntries().Len() != sealed {
		t.Fatalf("wrong first roll or reserve: %+v -> %+v", before, first)
	}
	checkStatsAgainstReplay(t, db)
	if err := db.BatchPut([]Entry{{Key: []byte("insert"), Value: large}}); err != nil {
		t.Fatal(err)
	}
	second := db.store.Current
	entries := db.store.CatalogEntries()
	if second.ActiveID == first.ActiveID || second.LastUserSequence != first.LastUserSequence+1 ||
		second.PublicationGeneration != first.PublicationGeneration+1 ||
		second.Reserve != first.Reserve || entries.Len() != sealed+1 ||
		entries.At(sealed).ID != first.ActiveID || entries.At(sealed).PhysicalBytes() != first.Reserve.DataEnd {
		t.Fatalf("wrong second roll or reserve: %+v -> %+v", first, second)
	}
	for key, want := range map[string]string{"replace": "original", "remove": "kept by pin"} {
		if got, err := pin.Get([]byte(key)); err != nil || string(got) != want {
			t.Fatalf("pinned %q: %q, %v", key, got, err)
		}
	}
	checkStatsAgainstReplay(t, db)
	if err := pin.Close(); err != nil {
		t.Fatal(err)
	}

	tooLarge := reservedWriteTarget - format.SegmentHeaderBytes - format.RecordHeaderBytes - len("insert") - reservedWriteSlots*reservedWriteBytes + 1
	expectReservedWriteOutcome(t, db.Put([]byte("insert"), bytes.Repeat([]byte("x"), tooLarge)), ErrPublicationReserve, NotApplied)
	expectReservedWriteOutcome(t, db.Put(bytes.Repeat([]byte("k"), 65), nil), ErrRecoveryCapacity, NotApplied)
	if db.store.Current != second {
		t.Fatal("capacity refusal changed selected frontier")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openReservedWriteFixture(t, dir, opts, nil)
	wantValue(t, db, "replace", string(large))
	wantValue(t, db, "insert", string(large))
	if _, err := db.Get([]byte("remove")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Delete did not survive Full: %v", err)
	}
	if err := db.ApplyReservedMixed(1, func(int) MixedOp {
		return MixedOp{Key: []byte("replace"), Value: []byte("reserved replacement")}
	}); err != nil {
		t.Fatal(err)
	}
	held := db.store.Current
	mustPut(t, db, "following", string(large))
	if f := db.store.Current; f.ActiveID == held.ActiveID || f.LastUserSequence != held.LastUserSequence+1 ||
		f.Reserve.Remaining != reservedWriteSlots-1 {
		t.Fatalf("ordinary write after reserved replacement lost the held cut: %+v", f)
	}
	checkStatsAgainstReplay(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openReservedWriteFixture(t, dir, opts, nil)
	wantValue(t, db, "replace", "reserved replacement")
	wantValue(t, db, "following", string(large))
	if _, err := db.CompactByKey(t.Context()); err != nil {
		t.Fatal(err)
	}
	ordered := db.store.Current
	mustPut(t, db, "insert", string(large))
	if f := db.store.Current; f.ActiveID == ordered.ActiveID || f.LastUserSequence != ordered.LastUserSequence+1 ||
		f.Reserve.Remaining != ordered.Reserve.Remaining {
		t.Fatalf("ordinary rollover after ordered compaction lost the hold: %+v -> %+v", ordered, f)
	}
	checkStatsAgainstReplay(t, db)
}

func TestReservedOrdinaryRollPublicationOutcomes(t *testing.T) {
	for _, test := range []struct {
		point   string
		cause   error
		outcome Outcome
	}{
		{"rotation.reserve.data.write:before", syscall.ENOSPC, NotApplied},
		{"rotation.catalog.sync:before", syscall.EDQUOT, NotApplied},
		{"rotation.current.exchange:before", syscall.ENOSPC, NotApplied},
		{"rotation.current.exchange:after", syscall.EIO, Unknown},
		{"rotation.close:after", syscall.EIO, Committed},
	} {
		t.Run(test.point, func(t *testing.T) {
			dir, opts := reservedWriteFixture(t)
			point := test.point
			db := openReservedWriteFixture(t, dir, opts, &storage.IO{Hook: func(at string) error {
				if at == point {
					return test.cause
				}
				return nil
			}})
			before := db.store.Current
			names := selectedWriteFiles(t, dir)
			update := bytes.Repeat([]byte("a"), 5000)
			err := db.Put([]byte("replace"), update)
			expectReservedWriteOutcome(t, err, test.cause, test.outcome)
			switch test.outcome {
			case NotApplied:
				if !errors.Is(err, ErrNoSpace) || errors.Is(err, ErrPublicationReserve) ||
					db.store.Current != before || !slices.Equal(names, selectedWriteFiles(t, dir)) {
					t.Fatalf("private refusal misreported capacity or left output: %v", err)
				}
				wantValue(t, db, "replace", "original")
				point = ""
				mustPut(t, db, "replace", string(update)) // Retry on the same healthy handle.
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
			case Unknown, Committed:
				if _, err := db.Get([]byte("replace")); !errors.Is(err, ErrUnhealthy) {
					t.Fatalf("handle not fenced: %v", err)
				}
				if n := len(selectedWriteFiles(t, dir)); n != len(names)+2 {
					t.Fatalf("missing old or candidate DATA/MANIFEST after the fence: %d files", n)
				}
				if err := db.Close(); !errors.Is(err, test.cause) {
					t.Fatalf("Close did not report the retained failure: %v", err)
				}
			}
			db = openReservedWriteFixture(t, dir, opts, nil)
			wantValue(t, db, "replace", string(update))
			if f := db.store.Current; f.LastUserSequence != before.LastUserSequence+1 ||
				f.PublicationGeneration != before.PublicationGeneration+1 || f.Reserve.Remaining != reservedWriteSlots {
				t.Fatalf("Full selected wrong cut after roll: %+v", f)
			}
			checkStatsAgainstReplay(t, db)
		})
	}
}

func selectedWriteFiles(t *testing.T, dir string) []string {
	t.Helper()
	data, err := filepath.Glob(filepath.Join(dir, "DATA-*"))
	if err != nil {
		t.Fatal(err)
	}
	catalogs, err := filepath.Glob(filepath.Join(dir, "MANIFEST-*"))
	if err != nil {
		t.Fatal(err)
	}
	return append(data, catalogs...)
}

func expectReservedWriteOutcome(t *testing.T, err, cause error, outcome Outcome) {
	t.Helper()
	var op *OpError
	if !errors.Is(err, cause) || !errors.As(err, &op) || op.Outcome != outcome {
		t.Fatalf("expected %s with %v, got %v", outcome, cause, err)
	}
}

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
	return reservedWriteFixtureWithPlan(t, storage.PublicationReserve{
		Batches: reservedWriteSlots, BatchBytes: reservedWriteBytes,
	})
}

func reservedWriteFixtureWithPlan(t *testing.T, plan storage.PublicationReserve) (string, Options) {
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
	if err := ProvisionPublicationReserve(t.Context(), dir, opts, plan); err != nil {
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

func TestReservedOverwriteOnlyStillRequiresFreshOpenAndExistingKeys(t *testing.T) {
	dir, opts := reservedWriteFixture(t)
	db := openReservedWriteFixture(t, dir, opts, nil)
	apply := func(key string, remove bool) error {
		return db.ApplyReservedMixed(1, func(int) MixedOp {
			return MixedOp{Key: []byte(key), Value: []byte("replacement"), Delete: remove}
		})
	}
	before := db.store.Current
	expectReservedWriteOutcome(t, apply("insert", false), ErrPublicationReserve, NotApplied)
	expectReservedWriteOutcome(t, apply("remove", true), ErrPublicationReserve, NotApplied)
	if db.store.Current != before {
		t.Fatal("overwrite-only refusal changed selection")
	}
	if err := apply("replace", false); err != nil {
		t.Fatal(err)
	}
	selected := db.store.Current
	expectReservedWriteOutcome(t, apply("remove", false), ErrPublicationReserve, NotApplied)
	if db.store.Current != selected || selected.Reserve.Remaining != before.Reserve.Remaining-1 ||
		selected.Reserve.BatchRecords != 0 {
		t.Fatalf("overwrite-only contract changed: %+v -> %+v", before, selected)
	}
}

func TestReservedMixedPrefixPreservesPinsAndConsumesOnlySelections(t *testing.T) {
	dir, opts := reservedWriteFixtureWithPlan(t, storage.PublicationReserve{Batches: 4, BatchBytes: 512, BatchRecords: 6})
	db := openReservedWriteFixture(t, dir, opts, nil)
	apply := func(ops ...MixedOp) error {
		return db.ApplyReservedMixed(len(ops), func(i int) MixedOp { return ops[i] })
	}
	put := func(key, value string) MixedOp { return MixedOp{Key: []byte(key), Value: []byte(value)} }
	del := func(key string) MixedOp { return MixedOp{Key: []byte(key), Delete: true} }
	wantCut := func(old format.Frontier, slots uint32, records int) {
		t.Helper()
		f := db.store.Current
		if f.Reserve.Remaining != slots || f.Reserve.BatchRecords != 6 ||
			f.ActiveID != old.ActiveID || f.LastUserSequence != old.LastUserSequence+uint64(records) ||
			f.PublicationGeneration != old.PublicationGeneration+1 {
			t.Fatalf("unexpected mixed selection: %+v -> %+v", old, f)
		}
	}
	before := db.store.Current
	tooMany := slices.Repeat([]MixedOp{put("replace", "duplicate")}, 7)
	expectReservedWriteOutcome(t, apply(tooMany...), ErrPublicationReserve, NotApplied)
	expectReservedWriteOutcome(t, apply(put("replace", string(make([]byte, 512)))), ErrPublicationReserve, NotApplied)
	expectReservedWriteOutcome(t, apply(put(string(make([]byte, 65)), "wide key")), ErrRecoveryCapacity, NotApplied)
	if err := apply(del("absent")); err != nil || db.store.Current != before {
		t.Fatalf("bound refusal or absent Delete changed selection: %v", err)
	}
	firstPin, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer firstPin.Close()
	if err := apply(put("insert", "discarded"), del("remove"), put("replace", "first"), del("absent"), put("insert", "new")); err != nil {
		t.Fatal(err)
	}
	wantCut(before, 3, 3)
	first := db.store.Current
	secondPin, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer secondPin.Close()
	if err := apply(put("replace", "second"), del("insert"), put("next", "live")); err != nil {
		t.Fatal(err)
	}
	wantCut(first, 2, 3)
	wantValue(t, db, "replace", "second")
	for _, want := range []struct {
		pin        *Snapshot
		key, value string
	}{
		{firstPin, "remove", "kept by pin"},
		{firstPin, "replace", "original"},
		{secondPin, "replace", "first"},
		{secondPin, "insert", "new"},
	} {
		if got, err := want.pin.Get([]byte(want.key)); err != nil || string(got) != want.value {
			t.Fatalf("pinned %q: %q, %v", want.key, got, err)
		}
	}
	if err := errors.Join(firstPin.Close(), secondPin.Close()); err != nil {
		t.Fatal(err)
	}
	second := db.store.Current
	if err := db.Delete([]byte("absent")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ordinary Delete did not attempt mutation: %v", err)
	}
	expectReservedWriteOutcome(t, apply(put("replace", "too late")), ErrPublicationReserve, NotApplied)
	if db.store.Current != second {
		t.Fatal("excluded attempt changed selection")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openReservedWriteFixture(t, dir, opts, nil)
	if err := apply(put("replace", "third"), put("next", "still live")); err != nil {
		t.Fatal(err)
	}
	wantCut(second, 1, 2)
	third := db.store.Current
	if err := apply(del("next")); err != nil {
		t.Fatal(err)
	}
	wantCut(third, 0, 1)
	exhausted := db.store.Current
	expectReservedWriteOutcome(t, apply(put("replace", "exhausted")), ErrPublicationReserve, NotApplied)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openReservedWriteFixture(t, dir, opts, nil)
	if db.store.Current != exhausted {
		t.Fatal("exhaustion changed on Full replay")
	}
	expectReservedWriteOutcome(t, apply(put("replace", "exhausted")), ErrPublicationReserve, NotApplied)
	wantValue(t, db, "replace", "third")
	for _, key := range []string{"remove", "insert", "next"} {
		if _, err := db.Get([]byte(key)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("resurrected %q after Full: %v", key, err)
		}
	}
}

func TestReservedMixedKeepsAllowanceAcrossOrdinaryLayouts(t *testing.T) {
	dir, opts := reservedWriteFixtureWithPlan(t, storage.PublicationReserve{Batches: 2, BatchBytes: 512, BatchRecords: 6})
	db := openReservedWriteFixture(t, dir, opts, nil)
	apply := func() error {
		return db.ApplyReservedMixed(1, func(int) MixedOp {
			return MixedOp{Key: []byte("replace"), Value: []byte("selected")}
		})
	}
	if err := apply(); err != nil {
		t.Fatal(err)
	}
	hold := db.store.Current.Reserve
	if err := db.ApplyStagedWithLeases(t.Context(), func(yield func(MixedOp, error) bool) {
		yield(MixedOp{Key: []byte("staged"), Value: bytes.Repeat([]byte("x"), 5000)}, nil)
	}, StagedApplyLeases{}); err != nil {
		t.Fatal(err)
	}
	expectReservedWriteOutcome(t, apply(), ErrPublicationReserve, NotApplied)
	if _, err := db.CompactByKey(t.Context()); err != nil {
		t.Fatal(err)
	}
	mustPut(t, db, "ordinary", string(bytes.Repeat([]byte("y"), 5000)))
	latest := db.store.Current
	if latest.Reserve.BatchRecords != hold.BatchRecords || latest.Reserve.BatchBytes != hold.BatchBytes || latest.Reserve.Remaining != hold.Remaining {
		t.Fatalf("ordinary layout changed mixed limits or count: %+v -> %+v", hold, latest.Reserve)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openReservedWriteFixture(t, dir, opts, nil)
	wantValue(t, db, "staged", string(bytes.Repeat([]byte("x"), 5000)))
	wantValue(t, db, "ordinary", string(bytes.Repeat([]byte("y"), 5000)))
	if err := apply(); err != nil {
		t.Fatal(err)
	}
}

func TestReservedMixedRefusesUnderfitWorkspace(t *testing.T) {
	dir, opts := reservedWriteFixtureWithPlan(t, storage.PublicationReserve{Batches: 3, BatchBytes: 512, BatchRecords: 6})
	name := filepath.Join(dir, ".tarp-reserved-work")
	stat, err := os.Stat(name)
	if err != nil {
		t.Fatal(err)
	}
	// v1's small scratch allowance cannot stand in for v2's workspace.
	if err := os.Truncate(name, platform.RecoveryArenaUnit); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(dir, "CURRENT"))
	if err != nil {
		t.Fatal(err)
	}
	if db, openErr := OpenWithIO(dir, opts, nil); openErr == nil {
		db.Close()
		t.Fatal("accepted underfit mixed workspace")
	} else {
		err = openErr
	}
	expectReservedWriteOutcome(t, err, ErrPublicationReserve, NotApplied)
	if after, err := os.ReadFile(filepath.Join(dir, "CURRENT")); err != nil || !bytes.Equal(after, before) {
		t.Fatalf("invalid workspace changed selector of %d-byte provision: %v", stat.Size(), err)
	}
}

func TestReservedMixedSelectionErrorsAdjudicateWithoutSpendingAnotherSlot(t *testing.T) {
	for _, test := range []struct {
		point   string
		outcome Outcome
	}{
		{"index.prepare:before", NotApplied},
		{"reserved.current.exchange:before", NotApplied},
		{"reserved.current.exchange:after", Unknown},
		{"reserved.current.dirsync:after", Committed},
	} {
		t.Run(test.point, func(t *testing.T) {
			dir, opts := reservedWriteFixtureWithPlan(t, storage.PublicationReserve{Batches: 3, BatchBytes: 512, BatchRecords: 6})
			var db *DB
			point := ""
			db = openReservedWriteFixture(t, dir, opts, &storage.IO{Hook: func(at string) error {
				if at != point {
					return nil
				}
				if test.outcome == Committed {
					db.poison(syscall.EIO)
					return nil
				}
				return syscall.EIO
			}})
			attempt := func(key, remove string) error {
				ops := []MixedOp{{Key: []byte(key), Value: []byte("added")}, {Key: []byte(remove), Delete: true}}
				return db.ApplyReservedMixed(len(ops), func(i int) MixedOp { return ops[i] })
			}
			if err := attempt("first", "replace"); err != nil {
				t.Fatal(err)
			}
			before := db.store.Current
			point = test.point
			err := attempt("last", "remove")
			expectReservedWriteOutcome(t, err, syscall.EIO, test.outcome)
			if test.outcome == Unknown && !errors.Is(err, ErrCommitUncertain) {
				t.Fatalf("uncertain exchange lost outcome category: %v", err)
			}
			if test.point == "index.prepare:before" {
				point = ""
				expectReservedWriteOutcome(t, attempt("last", "remove"), ErrPublicationReserve, NotApplied)
			} else if _, err := db.ReservedBatchesRemaining(); !errors.Is(err, ErrUnhealthy) {
				t.Fatalf("I/O outcome did not fence handle: %v", err)
			}
			if err := db.Close(); err != nil && !errors.Is(err, syscall.EIO) {
				t.Fatal(err)
			}
			db = openReservedWriteFixture(t, dir, opts, nil)
			wantValue(t, db, "first", "added")
			got := db.store.Current
			if test.outcome == NotApplied {
				if got != before {
					t.Fatalf("NotApplied changed selection: %+v -> %+v", before, got)
				}
				if _, err := db.Get([]byte("last")); !errors.Is(err, ErrNotFound) {
					t.Fatalf("unpublished record survived Full: %v", err)
				}
				wantValue(t, db, "remove", "kept by pin")
			} else {
				wantValue(t, db, "last", "added")
				if _, err := db.Get([]byte("remove")); !errors.Is(err, ErrNotFound) {
					t.Fatalf("selected Delete lost on Full: %v", err)
				}
				if got.Reserve.Remaining != before.Reserve.Remaining-1 ||
					got.LastUserSequence != before.LastUserSequence+2 || got.PublicationGeneration != before.PublicationGeneration+1 {
					t.Fatalf("Full recovered wrong selected count or DATA: %+v -> %+v", before, got)
				}
			}
			if err := attempt("resume", "remove"); err != nil {
				t.Fatal(err)
			}
			if f := db.store.Current; f.Reserve.Remaining != got.Reserve.Remaining-1 {
				t.Fatalf("resume did not use exactly one selected slot: %+v", f)
			}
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

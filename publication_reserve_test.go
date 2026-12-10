package tarp_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/anaregdesign/tarp"
)

func TestProvisionPublicationReserveRequiresDurableFullEnrollment(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	db, err := tarp.Open(dir, tarp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	current := filepath.Join(dir, "CURRENT")
	before, err := os.ReadFile(current)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".tarp-recovery"), []byte("not yet enrolled"), 0600); err != nil {
		t.Fatal(err)
	}
	opts := tarp.Options{RecoveryCapacity: tarp.RecoveryCapacity{MaxUserSequence: 20, MaxKeyBytes: 64}}
	err = tarp.ProvisionPublicationReserve(t.Context(), dir, opts, tarp.PublicationReserve{Batches: 1, BatchBytes: 388})
	var op *tarp.OpError
	if !errors.Is(err, tarp.ErrPublicationReserve) || !errors.As(err, &op) || op.Outcome != tarp.NotApplied {
		t.Fatalf("provision enrolled a non-Full database: %v", err)
	}
	if after, err := os.ReadFile(current); err != nil || !bytes.Equal(after, before) {
		t.Fatalf("refusal changed CURRENT: %v", err)
	}
}

func TestApplyReservedNeverFallsBackToAnOrdinaryWrite(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	db, err := tarp.Open(dir, tarp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	key := []byte("key")
	if err := db.Put(key, []byte("before")); err != nil {
		t.Fatal(err)
	}
	var batch tarp.WriteBatch
	batch.Put(key, []byte("after"))
	err = db.ApplyReserved(&batch)
	var op *tarp.OpError
	if !errors.Is(err, tarp.ErrPublicationReserve) || !errors.As(err, &op) || op.Outcome != tarp.NotApplied {
		t.Fatalf("unenrolled reserved write: %v", err)
	}
	if value, err := db.Get(key); err != nil || string(value) != "before" {
		t.Fatalf("refusal changed live value: %q, %v", value, err)
	}
	if _, err := db.ReservedBatchesRemaining(); !errors.Is(err, tarp.ErrPublicationReserve) {
		t.Fatalf("unenrolled database reported a reserve: %v", err)
	}
	if err := db.Apply(&batch); err != nil {
		t.Fatalf("ordinary Apply was affected by refusal: %v", err)
	}
}

func TestCheckMixedReserveReportsUnenrolledAndClosed(t *testing.T) {
	db, err := tarp.Open(filepath.Join(t.TempDir(), "db"), tarp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := db.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	shape := tarp.MixedReserveShape{Inputs: 1, EncodedBytes: 56, MaxKeyBytes: 3, MaxEntryPayloadBytes: 8}
	fit, err := db.CheckMixedReserve(1, shape)
	if !errors.Is(err, tarp.ErrPublicationReserve) || fit != (tarp.MixedReserveFit{Sequence: 1}) {
		t.Fatalf("unenrolled check: %+v, %v", fit, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if fit, err := db.CheckMixedReserve(1, shape); !errors.Is(err, tarp.ErrClosed) || fit != (tarp.MixedReserveFit{}) {
		t.Fatalf("closed check exposed a cut: %+v, %v", fit, err)
	}
}

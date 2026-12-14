package tarp_test

import (
	"errors"
	"testing"

	"github.com/anaregdesign/tarp"
)

func TestScrubAndIndexedRecoveryDefault(t *testing.T) {
	dir := t.TempDir()
	db := openPublicDB(t, dir, tarp.Options{})
	if err := db.Put([]byte("k"), []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckpointIndex(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("k"), []byte("two")); err != nil {
		t.Fatal(err)
	}
	if err := db.Scrub(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Scrub(t.Context()); !errors.Is(err, tarp.ErrClosed) {
		t.Fatalf("scrub after close = %v", err)
	}
	typed, err := tarp.OpenTyped(dir, tarp.Options{}, tarp.BytesCodec{}, tarp.BytesCodec{})
	if err != nil {
		t.Fatal(err)
	}
	defer typed.Close()
	if info := typed.RecoveryInfo(); info.Path != tarp.RecoveryFastCheckpointReplay || info.CoveredSequence != 2 || info.ChangedDataBytes > info.ReplayBudgetBytes {
		t.Fatalf("recovery = %+v", info)
	}
	if err := typed.Scrub(t.Context()); err != nil {
		t.Fatal(err)
	}
	if value, err := typed.Get([]byte("k")); err != nil || string(value) != "two" {
		t.Fatalf("got %q %v", value, err)
	}
}

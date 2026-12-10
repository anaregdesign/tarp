package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/index"
	"github.com/anaregdesign/tarp/internal/publication"
)

func TestRecoveryCapacityCannotBeDroppedOrChangedOnOpen(t *testing.T) {
	dir := t.TempDir()
	s, err := openTestStore(t, dir, Config{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	limits := RecoveryCapacity{MaxUserSequence: 20, MaxKeyBytes: 4}
	frontier := s.Current
	frontier.Recovery = format.RecoveryLimits{MaxUserSequence: 20, MaxKeyBytes: 4}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "CURRENT")
	accepted := format.EncodeFrontier(frontier)
	if err := os.WriteFile(path, accepted, 0600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		opts RecoveryCapacity
	}{
		{"omitted along with the arena", RecoveryCapacity{}},
		{"changed", RecoveryCapacity{MaxUserSequence: 21, MaxKeyBytes: 4}},
		{"matching but not provisioned", limits},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, _, err := OpenIndexed(t.Context(), dir, Config{RecoveryCapacity: test.opts}, true, nil, func(*Store) (index.Backend, error) {
				t.Fatal("incompatible open attempted to build an index")
				return nil, nil
			}, nil)
			if !errors.Is(err, ErrRecoveryCapacity) {
				t.Fatalf("expected explicit recovery capacity error, got %v", err)
			}
			if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, accepted) {
				t.Fatalf("refusal changed CURRENT: %v", err)
			}
		})
	}
}

func TestRecoveryCapacityNeverInspectsOrRetiresOptionalIndex(t *testing.T) {
	dir := t.TempDir()
	s := &Store{Dir: dir}
	s.Current.Recovery = format.RecoveryLimits{MaxUserSequence: 20, MaxKeyBytes: 4}
	name := IndexName(s.Current.UUID, 7)
	if err := os.Symlink("absent", filepath.Join(dir, name)); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var listing directoryListing
	if err := s.inspectNames(t.Context(), entries, &listing); err != nil {
		t.Fatalf("unusable derived INDEX obstructed recovery: %v", err)
	}
	if len(listing.objects) != 0 || s.nextID != 7 {
		t.Fatalf("optional INDEX queued for retirement or not reserved: %+v, nextID=%d", listing, s.nextID)
	}
}

func TestRecoveryCapacityRefusesBeforeFrontierPublication(t *testing.T) {
	dir := t.TempDir()
	s, err := openTestStore(t, dir, Config{Handles: 1, TargetSegmentBytes: 256}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.Config.RecoveryCapacity = RecoveryCapacity{MaxUserSequence: 2, MaxKeyBytes: 4}
	healthy := func() error { return nil }
	if _, err := s.Append(format.Put, []byte("keep"), []byte("accepted"), healthy); err != nil {
		t.Fatal(err)
	}
	current := filepath.Join(dir, "CURRENT")
	accepted, err := os.ReadFile(current)
	if err != nil {
		t.Fatal(err)
	}
	expectRefusal := func(err error) {
		t.Helper()
		var failure *Fault
		if !errors.Is(err, ErrRecoveryCapacity) || !errors.As(err, &failure) || failure.Outcome != publication.NotApplied || failure.Unsafe {
			t.Fatalf("not a safe capacity refusal: %v", err)
		}
		if got, err := os.ReadFile(current); err != nil || !bytes.Equal(got, accepted) {
			t.Fatalf("refusal changed CURRENT: %v", err)
		}
	}
	_, err = s.Append(format.Put, []byte("longer"), nil, healthy)
	expectRefusal(err)
	_, err = s.AppendBatch(format.Put, []Entry{{Key: []byte("a")}, {Key: []byte("b")}}, healthy)
	expectRefusal(err)
	staged, err := s.BeginStagedAppend()
	if err != nil {
		t.Fatal(err)
	}
	defer staged.Discard()
	if _, err := staged.Append(format.Put, []byte("next"), nil, nil); err != nil {
		t.Fatal(err)
	}
	_, err = staged.Append(format.Put, []byte("over"), nil, nil)
	expectRefusal(err)
	_, err = staged.Publish(t.Context(), healthy, nil)
	expectRefusal(err)
	if err := staged.Discard(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(format.Put, []byte("next"), nil, healthy); err != nil {
		t.Fatalf("capacity refusal prevented a fitting commit: %v", err)
	}
}

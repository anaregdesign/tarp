//go:build tarpsinglesync && (amd64 || arm64)

package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/platform"
	"github.com/anaregdesign/tarp/internal/publication"
)

func singleSyncStore(t *testing.T) *Store {
	t.Helper()
	t.Setenv("TARP_SINGLE_SYNC_MEDIA", "ordered-xattr")
	s, err := openTestStore(t, t.TempDir(), Config{Handles: 1, TargetSegmentBytes: 1 << 20, MaxRecordBytes: 1 << 18}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func appendSelection(t *testing.T, s *Store, value string) {
	t.Helper()
	if _, err := s.Append(format.Put, []byte("k"), []byte(value), func() error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestSingleSyncActivationSteadyStateAndCatalogReplacement(t *testing.T) {
	s := singleSyncStore(t)
	var points []string
	s.IO = &IO{Hook: func(p string) error {
		if strings.HasSuffix(p, "sync:after") || p == "current.rename:after" || p == "selector.write:after" {
			points = append(points, p)
		}
		return nil
	}}
	check := func(want ...string) {
		t.Helper()
		if !slices.Equal(points, want) {
			t.Fatalf("barriers = %v, want %v", points, want)
		}
		points = nil
		image, err := Validate(t.Context(), s.Dir)
		if err != nil {
			t.Fatal(err)
		}
		if image.Current != s.Current {
			t.Fatal("logical frontier disagrees with recovery")
		}
	}
	activation := []string{"selector.write:after", "data.sync:after", "current.rename:after", "current.dirsync:after"}
	appendSelection(t, s, "one")
	check(activation...)
	a := s.Current
	if _, err := s.AppendBatch(format.Put, []Entry{{[]byte("k"), []byte("two")}, {[]byte("j"), []byte("three")}}, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	check("selector.write:after", "data.sync:after")
	if s.anchor == nil || *s.anchor != a || s.Current.LastUserSequence != a.LastUserSequence+2 {
		t.Fatal("steady state changed the physical marker or split the group")
	}
	candidate := s.Current
	candidate.PublicationGeneration++
	if err := s.publishCatalogBase(s.Catalog, s.catalogEntries, candidate, "", nil); err != nil {
		t.Fatal(err)
	}
	if s.anchor != nil {
		t.Fatal("catalog replacement left stale selector active")
	}
	points = nil
	appendSelection(t, s, "four")
	check(activation...)
	if err := s.Rotate(); err != nil {
		t.Fatal(err)
	}
	if s.anchor != nil {
		t.Fatal("rotation left stale selector active")
	}
	points = nil
	appendSelection(t, s, "five")
	check(activation...)
	appendSelection(t, s, "six")
	check("selector.write:after", "data.sync:after")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TARP_SINGLE_SYNC_MEDIA", "")
	if opened, err := openTestStore(t, s.Dir, s.Config, nil); opened != nil || !errors.Is(err, format.ErrUnsupported) {
		t.Fatalf("missing declaration allowed anchor: %v", err)
	}
	t.Setenv("TARP_SINGLE_SYNC_MEDIA", "ordered-xattr")
	opened, err := openTestStore(t, s.Dir, s.Config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	if opened.Current != s.Current || opened.anchor == nil {
		t.Fatal("reopen lost anchor")
	}
	opened.IO = s.IO
	appendSelection(t, opened, "seven")
	if !slices.Equal(points, []string{"selector.write:after", "data.sync:after"}) {
		t.Fatalf("re-activated on reopen: %v", points)
	}
}

func TestSingleSyncErrorsRetainWholeSelectedGroup(t *testing.T) {
	for _, tc := range []struct {
		phase      string
		activation bool
		outcome    publication.Outcome
		applied    bool
	}{
		{"selector.write:after", true, publication.NotApplied, false},
		{"data.sync:after", true, publication.NotApplied, false},
		{"current.rename:before", true, publication.Unknown, false},
		{"current.rename:after", true, publication.Unknown, true},
		{"data.write:after", false, publication.NotApplied, false},
		{"selector.write:before", false, publication.Unknown, false},
		{"selector.write:after", false, publication.Unknown, true},
		{"data.sync:before", false, publication.Unknown, true},
		{"data.sync:after", false, publication.Unknown, true},
	} {
		mode := "steady/"
		if tc.activation {
			mode = "activate/"
		}
		t.Run(mode+tc.phase, func(t *testing.T) {
			s := singleSyncStore(t)
			if !tc.activation {
				appendSelection(t, s, "seed")
			}
			before := s.Current
			cut := errors.New("cut")
			s.IO = &IO{Hook: func(p string) error {
				if p == tc.phase {
					return cut
				}
				return nil
			}}
			_, err := s.AppendBatch(format.Put, []Entry{{[]byte("a"), []byte("one")}, {[]byte("b"), []byte("two")}}, func() error { return nil })
			var f *Fault
			if !errors.Is(err, cut) || !errors.As(err, &f) || f.Outcome != tc.outcome || !f.Unsafe || s.Current != before {
				t.Fatalf("fault = %v, current = %+v", err, s.Current)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			want := before.LastUserSequence
			if tc.applied {
				want += 2
			}
			for range 2 {
				opened, err := openTestStore(t, s.Dir, s.Config, nil)
				if err != nil {
					t.Fatal(err)
				}
				if opened.Current.LastUserSequence != want {
					t.Errorf("got sequence %d, want %d", opened.Current.LastUserSequence, want)
				}
				if err := opened.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestSingleSyncNeverFallsBackOnSelectedDamage(t *testing.T) {
	for _, damage := range []string{"missing", "short", "long", "checksum", "new selector before DATA", "valid record with wrong digest"} {
		t.Run(damage, func(t *testing.T) {
			s := singleSyncStore(t)
			appendSelection(t, s, "one")
			old := s.Current
			appendSelection(t, s, "two")
			path := s.active.Name()
			var err error
			switch damage {
			case "missing":
				err = syscall.Removexattr(path, "user.tarp.frontier")
			case "short":
				err = platform.WriteSelector(s.active, []byte{0}, true)
			case "long":
				err = platform.WriteSelector(s.active, make([]byte, format.SelectorBytes+1), true)
			case "checksum":
				err = platform.WriteSelector(s.active, make([]byte, format.SelectorBytes), true)
			case "new selector before DATA":
				err = s.active.Truncate(old.ActiveCommittedEndOffset)
			case "valid record with wrong digest":
				_, err = s.active.WriteAt(format.EncodeRecord(format.Put, s.Current.LastUserSequence, []byte("k"), []byte("bad")), old.ActiveCommittedEndOffset)
			}
			if err = errors.Join(err, s.Close()); err != nil {
				t.Fatal(err)
			}
			bytesBefore, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			garbage := filepath.Join(s.Dir, DataName(old.UUID, 100))
			if err := os.WriteFile(garbage, []byte("preserve"), 0600); err != nil {
				t.Fatal(err)
			}
			for _, indexed := range []bool{false, true} {
				cfg := s.Config
				cfg.IndexedOpen = indexed
				if opened, err := openTestStore(t, s.Dir, cfg, nil); opened != nil || !errors.Is(err, ErrCorrupt) {
					t.Fatalf("damaged selector accepted: %v", err)
				}
				if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, bytesBefore) {
					t.Fatalf("modified DATA: %v", err)
				}
				if _, err := os.Stat(garbage); err != nil {
					t.Fatalf("cleaned before validation: %v", err)
				}
			}
		})
	}
}

func TestSingleSyncInterruptedRecoveryPreservesTheSelectedEnd(t *testing.T) {
	s := singleSyncStore(t)
	appendSelection(t, s, "seed")
	appendSelection(t, s, "ack")
	if _, err := s.active.WriteAt([]byte("uncommitted"), s.Current.ActiveCommittedEndOffset); err != nil {
		t.Fatal(err)
	}
	path := s.active.Name()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	for _, cut := range []string{"recover.selector.sync:before", "recover.selector.sync:after", "recover.current.dirsync:after", "recover.truncate:before", "recover.truncate:after"} {
		fail := errors.New(cut)
		fs := &IO{Hook: func(p string) error {
			if p == cut {
				return fail
			}
			return nil
		}}
		if opened, err := openTestStore(t, s.Dir, s.Config, fs); opened != nil || !errors.Is(err, fail) {
			t.Fatalf("expected %s, got %v", cut, err)
		}
		want := s.Current.ActiveCommittedEndOffset
		if cut != "recover.truncate:after" {
			want += int64(len("uncommitted"))
		}
		if st, err := os.Stat(path); err != nil || st.Size() != want {
			t.Fatalf("unexpected file size after %s: %v", cut, err)
		}
	}
	opened, err := openTestStore(t, s.Dir, s.Config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.Close()
	if opened.Current != s.Current {
		t.Fatal("recovery changed selected end")
	}
}

func TestSingleSyncRepairInspectionDuringPublication(t *testing.T) {
	t.Setenv("TARP_SINGLE_SYNC_MEDIA", "ordered-xattr")
	TestCurrentOnlineRepairChecksDuringPublication(t)
}

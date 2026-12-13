package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/anaregdesign/tarp/internal/format"
)

// One durable frontier selects the whole batch. No new marker inode or
// per-record barrier is needed to advance it.
func TestCurrentBatchReusesMarkerAndSynchronizesTwice(t *testing.T) {
	s, err := openTestStore(t, t.TempDir(), Config{Handles: 1, TargetSegmentBytes: 1 << 20}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	dir := filepath.Join(s.Dir, "CURRENT")
	before := s.Current
	name := markerName(before)
	if len(name) != 205 || name != strings.ToUpper(name) || strings.Contains(name, "=") {
		t.Fatalf("noncanonical initial name %s", name)
	}
	st, err := os.Lstat(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	var calls []string
	s.IO = &IO{Hook: func(point string) error {
		if strings.HasSuffix(point, "sync:after") || strings.HasSuffix(point, "rename:after") {
			calls = append(calls, point)
		}
		if point == "current.dirsync:after" && s.Current != before {
			t.Error("in-memory frontier advanced before sync returned")
		}
		return nil
	}}
	if _, err := s.AppendBatch(format.Put, []Entry{{[]byte("k"), []byte("v")}, {[]byte("k2"), []byte("v2")}}, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	want := []string{"data.sync:after", "current.rename:after", "current.dirsync:after"}
	if !slices.Equal(calls, want) {
		t.Fatalf("got %v, want %v", calls, want)
	}
	after := s.Current
	if after.LastUserSequence != before.LastUserSequence+2 || after.PublicationGeneration != before.PublicationGeneration+1 {
		t.Fatalf("invalid batch frontier %+v", after)
	}
	next, err := os.Lstat(filepath.Join(dir, markerName(after)))
	if err != nil || !os.SameFile(st, next) || next.Size() != 0 {
		t.Fatalf("marker inode or size changed: %v", err)
	}
	if b, err := readCurrent(dir); err != nil || !bytes.Equal(b, format.EncodeFrontier(after)) {
		t.Fatalf("cannot recover the selected frontier: %v", err)
	}
}

func TestCurrentRejectsInvalidSelectionWithoutCleanup(t *testing.T) {
	for _, damage := range []string{"empty", "duplicate", "root link", "marker link", "directory", "nonempty", "lowercase", "padding", "unused bits", "checksum", "regular CURRENT"} {
		t.Run(damage, func(t *testing.T) {
			dir := t.TempDir()
			cfg := Config{Handles: 1, TargetSegmentBytes: 1 << 20}
			s, err := openTestStore(t, dir, cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			before := s.Current
			if _, err := s.Append(format.Put, []byte("k"), []byte("v"), func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			root := filepath.Join(dir, "CURRENT")
			name := markerName(s.Current)
			selected := filepath.Join(root, name)
			spare := filepath.Join(t.TempDir(), "saved")
			require := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			want := ErrCorrupt
			switch damage {
			case "empty":
				require(os.Remove(selected))
			case "duplicate":
				require(os.WriteFile(filepath.Join(root, markerName(before)), nil, 0600))
			case "root link":
				require(os.Rename(root, spare))
				require(os.Symlink(spare, root))
			case "marker link":
				require(os.Rename(selected, spare))
				require(os.Symlink(spare, selected))
			case "directory":
				require(os.Remove(selected))
				require(os.Mkdir(selected, 0700))
			case "nonempty":
				require(os.WriteFile(selected, []byte("x"), 0600))
			case "lowercase":
				require(os.Rename(selected, spare))
				require(os.Rename(spare, filepath.Join(root, strings.ToLower(name))))
			case "padding":
				require(os.Rename(selected, selected+"==="))
			case "unused bits":
				const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
				i := strings.IndexByte(alphabet, name[len(name)-1])
				require(os.Rename(selected, selected[:len(selected)-1]+string(alphabet[i^1])))
			case "checksum":
				raw := format.EncodeFrontier(s.Current)
				raw[len(raw)-1] ^= 1
				require(os.Rename(selected, filepath.Join(root, markerEncoding.EncodeToString(raw))))
			case "regular CURRENT":
				require(os.Rename(root, spare))
				require(os.WriteFile(root, format.EncodeFrontier(s.Current), 0600))
				want = format.ErrUnsupported
			}
			orphan := filepath.Join(dir, DataName(s.Current.UUID, 100))
			require(os.WriteFile(orphan, []byte("preserve"), 0600))
			for _, indexed := range []bool{false, true} {
				cfg.IndexedOpen = indexed
				reopened, err := openTestStore(t, dir, cfg, nil)
				if reopened != nil {
					_ = reopened.Close()
					t.Fatal("opened damaged database")
				}
				if !errors.Is(err, want) {
					t.Fatalf("got %v, want %v", err, want)
				}
				if contents, err := os.ReadFile(orphan); err != nil || string(contents) != "preserve" {
					t.Fatalf("unexpected cleanup: %v", err)
				}
			}
		})
	}
}

func TestCurrentOnlineRepairChecksDuringPublication(t *testing.T) {
	s, err := openTestStore(t, t.TempDir(), Config{Handles: 1, TargetSegmentBytes: 1 << 20}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	uuid := s.Current.UUID
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		for {
			if err := s.checkRepairRoot(uuid); err != nil {
				done <- err
				return
			}
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
		}
	}()
	for range 32 {
		if _, err := s.Append(format.Put, []byte("k"), nil, func() error { return nil }); err != nil {
			t.Error(err)
			break
		}
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

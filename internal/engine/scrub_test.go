package engine

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"

	"github.com/anaregdesign/tarp/internal/storage"
)

func TestScrubPinsOneCutAndAllowsForegroundWrites(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var enter, exit sync.Once
	defer exit.Do(func() { close(release) })
	db := newTestDBWithHooks(t, Options{}, &storage.IO{Hook: func(point string) error {
		if point == "scrub.read:before" {
			enter.Do(func() { close(started); <-release })
		}
		return nil
	}}, parkedMaintenance())
	mustPut(t, db, "k", "before")
	complete := make(chan error, 1)
	go func() { complete <- db.Scrub(t.Context()) }()
	<-started
	if err := db.Scrub(t.Context()); !errors.Is(err, ErrBusy) {
		t.Fatalf("second scrub = %v", err)
	}
	mustPut(t, db, "k", "after")
	exit.Do(func() { close(release) })
	if err := <-complete; err != nil {
		t.Fatal(err)
	}
	wantValue(t, db, "k", "after")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := db.Scrub(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scrub = %v", err)
	}
	if err := db.Scrub(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestScrubChecksCachedAndObsoleteActiveRecords(t *testing.T) {
	db := newTestDBWithHooks(t, Options{}, nil, parkedMaintenance())
	mustPut(t, db, "k", "before")
	loc := testLoc(t, db, "k")
	mustPut(t, db, "k", "after")
	file, err := os.OpenFile(loc.Segment.Path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteAt([]byte{0xff}, loc.RecordOffset+loc.RecordBytes-1)
	if err = errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	wantValue(t, db, "k", "after")
	if err := db.Scrub(t.Context()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("scrub = %v", err)
	}
	if err := db.Put([]byte("next"), nil); !errors.Is(err, ErrUnhealthy) {
		t.Fatalf("write after active damage = %v", err)
	}
}

func TestScrubRepairsSealedData(t *testing.T) {
	db := newTestDBWithHooks(t, Options{}, nil, parkedMaintenance())
	mustPut(t, db, "k", "repair")
	loc := testLoc(t, db, "k")
	if err := db.ProtectParity(t.Context()); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(loc.Segment.Path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteAt([]byte{0xff}, loc.RecordOffset+loc.RecordBytes-1)
	if err = errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	if err := db.Scrub(t.Context()); err != nil {
		t.Fatal(err)
	}
	got, err := db.store.Read(loc, "k")
	if err != nil || string(got) != "repair" {
		t.Fatalf("DATA after repair = %q %v", got, err)
	}
}

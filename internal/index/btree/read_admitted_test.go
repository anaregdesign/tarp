package btree

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestAdmittedKeyRangeRefusesBeforeOverflowMaterialization(t *testing.T) {
	tr := openTest(t)
	tx := tr.Begin()
	long := strings.Repeat("z", 2*pageSize)
	if err := errors.Join(tx.Put("a", addr(1)), tx.Put(long, addr(2))); err != nil {
		t.Fatal(err)
	}
	tx.Commit()
	view := tr.View().(*view)
	defer view.Close()

	// Corrupt only the end of the large key's chain. Locating a key and
	// comparing its prefix can still run; materializing it must fail.
	root, err := tr.p.read(view.root)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := root.raw(1)
	if err != nil {
		t.Fatal(err)
	}
	tail, err := tr.p.read(raw.tail)
	if err != nil {
		t.Fatal(err)
	}
	for tail.link() != 0 {
		tail, err = tr.p.read(tail.link())
		if err != nil {
			t.Fatal(err)
		}
	}
	order.PutUint16(tail[6:8], uint16(tail.count()-1))

	calls := 0
	neverYield := func([]byte) bool {
		t.Fatal("an unmaterialized key was yielded")
		return false
	}
	refusal := errors.New("declined key workspace")
	err = view.RangeKeysWithAdmission(t.Context(), "", "", true, func(n int) error {
		calls++
		if n != len(long) || tr.Metrics().ReadWorkspaceBytes != 0 {
			t.Fatalf("overflow admission size %d with read permit %+v", n, tr.Metrics())
		}
		return refusal
	}, neverYield)
	if err != refusal || calls != 1 {
		t.Fatalf("refused overflow result = %v, calls = %d", err, calls)
	}

	err = view.RangeKeysWithAdmission(t.Context(), "", "", true, func(int) error { return nil }, neverYield)
	if !errors.Is(err, errPage) {
		t.Fatalf("admitting the same invalid chain returned %v", err)
	}

	calls = 0
	err = view.RangeKeysWithAdmission(t.Context(), "a", "", false, func(n int) error {
		calls++
		if n != 1 || tr.Metrics().ReadWorkspaceBytes != 0 {
			t.Fatalf("inline admission size %d with read permit %+v", n, tr.Metrics())
		}
		if _, found, err := view.Lookup("a"); err != nil || !found {
			t.Fatalf("admission callback could not reenter the same view: %t/%v", found, err)
		}
		return nil
	}, func(key []byte) bool {
		if string(key) != "a" || tr.Metrics().ReadWorkspaceBytes != 0 {
			t.Fatalf("yield %q with read permit %+v", key, tr.Metrics())
		}
		return false
	})
	if err != nil || calls != 1 {
		t.Fatalf("early break reached the next key: calls=%d, err=%v", calls, err)
	}
}

func TestAdmittedKeyRangeCancelsReadPermitWait(t *testing.T) {
	tr := openTest(t)
	tx := tr.Begin()
	if err := tx.Put("key", addr(1)); err != nil {
		t.Fatal(err)
	}
	tx.Commit()
	view := tr.View().(*view)
	defer view.Close()
	for range cap(tr.reads.slots) {
		if err := view.beginRead(); err != nil {
			t.Fatal(err)
		}
		defer tr.reads.release()
	}
	waiters := tr.reads.waits.Load()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	never := errors.New("a canceled scan reached admission")
	go func() {
		done <- view.RangeKeysWithAdmission(ctx, "", "", false, func(int) error { return never }, func([]byte) bool { return false })
	}()
	deadline := time.Now().Add(3 * time.Second)
	for tr.reads.waits.Load() == waiters && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if tr.reads.waits.Load() == waiters {
		t.Fatal("scan never reached the read permit wait")
	}
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("canceled read permit wait returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("canceled scan did not leave its permit wait")
	}
}

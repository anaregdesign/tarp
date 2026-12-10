package platform

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestRecoveryArenaReusesExtentsWithoutSharingScratchContents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "provision")
	length := 2 * RecoveryArenaUnit
	if err := os.WriteFile(path, bytes.Repeat([]byte{0x55}, int(length)), 0600); err != nil {
		t.Fatal(err)
	}
	open := func() *RecoveryArena {
		t.Helper()
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		return &RecoveryArena{file: f, size: length}
	}
	a := open()
	first, _ := a.OpenScratch()
	second, _ := a.OpenScratch()
	if _, err := first.WriteAt([]byte("abc"), RecoveryArenaUnit-1); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Write([]byte("can't fit")); !errors.Is(err, ErrRecoveryCapacity) {
		t.Fatalf("scratch took unprovisioned space: %v", err)
	}
	var got [4]byte
	if n, err := first.ReadAt(got[:], RecoveryArenaUnit-2); n != len(got) || err != nil || string(got[:]) != "\x00abc" {
		t.Fatalf("cross-unit read: %d, %q, %v", n, got, err)
	}
	if err := first.Truncate(RecoveryArenaUnit); err != nil {
		t.Fatal(err)
	}
	if _, err := second.WriteAt([]byte("x"), 2); err != nil {
		t.Fatalf("truncation did not return a scratch unit: %v", err)
	}
	if n, err := second.ReadAt(got[:], 0); n != 3 || !errors.Is(err, io.EOF) || string(got[:n]) != "\x00\x00x" {
		t.Fatalf("reused unit exposed prior bytes: %d, %q, %v", n, got[:n], err)
	}
	// Lose the logical mappings without orderly scratch-file cleanup.
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a = open()
	defer a.Close()
	replay, _ := a.OpenScratch()
	defer replay.Close()
	if _, err := replay.Write(bytes.Repeat([]byte{0x7a}, int(length))); err != nil {
		t.Fatalf("replacement handle did not regain full capacity: %v", err)
	}
	if st, err := os.Stat(path); err != nil || st.Size() != length {
		t.Fatalf("arena length changed: %v, %v", st, err)
	}
}

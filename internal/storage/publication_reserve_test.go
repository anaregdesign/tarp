package storage

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/publication"
)

func TestReservedOrdinaryAppendDiscardsPrivateRotationOnNoSpace(t *testing.T) {
	dir := t.TempDir()
	s, err := openTestStore(t, dir, Config{TargetSegmentBytes: 8192, Handles: 1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	healthy := func() error { return nil }
	old, err := s.Append(format.Put, []byte("old"), []byte("selected"), healthy)
	if err != nil {
		t.Fatal(err)
	}
	selector := filepath.Join(dir, "CURRENT")
	selectorBytes, err := os.ReadFile(selector)
	if err != nil {
		t.Fatal(err)
	}
	priorBytes, err := os.ReadFile(old.Segment.Path)
	if err != nil {
		t.Fatal(err)
	}
	// This test stops in the private DATA write, before ext4 extent verification.
	s.reserveEnrolled = true
	s.Current.Recovery = format.RecoveryLimits{MaxUserSequence: 20, MaxKeyBytes: 64}
	s.Current.Reserve = format.PublicationReserve{DataEnd: 4096, BatchBytes: 388, Remaining: 2}
	before := s.Current
	var candidate *DataSegment
	s.IO = &IO{WriteAt: func(f *os.File, b []byte, off int64) (int, error) {
		if candidate != nil && f.Name() == candidate.Path && off == format.SegmentHeaderBytes {
			n, err := f.WriteAt(b[:1], off)
			return n, errors.Join(err, syscall.ENOSPC)
		}
		return f.WriteAt(b, off)
	}}
	entries := []MixedEntry{
		{Kind: format.Put, Key: []byte("new"), Value: bytes.Repeat([]byte("v"), 4200)},
		{Kind: format.Delete, Key: []byte("old")},
	}
	_, err = s.AppendMixedBatchPrepared(entries, healthy, func(i int, loc Location) error {
		if i == 0 {
			candidate = loc.Segment
			if candidate == old.Segment || loc.RecordOffset != format.SegmentHeaderBytes {
				t.Fatalf("batch did not prepare final locations in private DATA: %+v", loc)
			}
		}
		return nil
	}, nil, false)
	var failed *Fault
	if !errors.Is(err, syscall.ENOSPC) || !errors.As(err, &failed) || failed.Outcome != publication.NotApplied || failed.Unsafe {
		t.Fatalf("private rotation should return a retryable space failure: %v", err)
	}
	if s.Current != before || candidate == nil || s.Segments[candidate.ID] != nil {
		t.Fatalf("failed rotation published state: %+v -> %+v", before, s.Current)
	}
	if _, err := os.Stat(candidate.Path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("known-unpublished DATA was not discarded: %v", err)
	}
	for path, want := range map[string][]byte{selector: selectorBytes, old.Segment.Path: priorBytes} {
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("refusal changed %s: %v", path, err)
		}
	}
}

func TestReservedAppendPreservesEachHeadroom(t *testing.T) {
	base := format.Frontier{PublicationGeneration: 10, LastUserSequence: 4, ActiveCommittedEndOffset: 2048,
		Recovery: format.RecoveryLimits{MaxUserSequence: 12, MaxKeyBytes: 64},
		Reserve:  format.PublicationReserve{DataEnd: 4096, BatchBytes: 400, Remaining: 3}}
	for _, test := range []struct {
		name  string
		limit func(*format.Frontier)
		count uint64
		size  int64
	}{
		{"new DATA cannot fit reserved tail", func(*format.Frontier) {}, 1, 2833},
		{"reserved sequences", func(f *format.Frontier) { f.LastUserSequence = 6 }, 1, 849},
		{"reserved generations", func(f *format.Frontier) { f.PublicationGeneration = math.MaxUint64 - 3 }, 1, 849},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := base
			test.limit(&before)
			s := &Store{Current: before, Config: Config{TargetSegmentBytes: 4096}}
			expectReserveRefusal(t, func() error {
				_, _, err := s.appendRecords(appendData{size: test.size, prepare: func(*DataSegment, int64) error {
					t.Fatal("out-of-envelope append reached index preparation")
					return nil
				}}, before.LastUserSequence+test.count, nil, nil, false)
				return err
			}())
			if s.Current != before {
				t.Fatal("refusal changed the selected frontier")
			}
			candidate, rotate, err := s.planReservedAppend(400, before.LastUserSequence+2, true)
			if err != nil || rotate || candidate.Reserve.Remaining != before.Reserve.Remaining-1 ||
				candidate.ActiveCommittedEndOffset != before.ActiveCommittedEndOffset+400 ||
				candidate.LastUserSequence != before.LastUserSequence+2 ||
				candidate.PublicationGeneration != before.PublicationGeneration+1 || s.Current != before {
				t.Fatalf("fitting reserved batch did not prepare exactly one slot: %+v, %v", candidate, err)
			}
		})
	}

	s := &Store{Current: base, Config: Config{TargetSegmentBytes: 4096}}
	if next, rotate, err := s.planReservedAppend(848, base.LastUserSequence+2, false); err != nil || rotate ||
		next.ActiveCommittedEndOffset != 2896 || next.Reserve != base.Reserve {
		t.Fatalf("ordinary append using exactly unreserved headroom: %+v, rotate=%t, %v", next, rotate, err)
	}
	if next, rotate, err := s.planReservedAppend(849, base.LastUserSequence+2, false); err != nil || !rotate ||
		next.ActiveCommittedEndOffset != format.SegmentHeaderBytes+849 || next.Reserve != base.Reserve {
		t.Fatalf("ordinary append transferring the reserve: %+v, rotate=%t, %v", next, rotate, err)
	}
	_, _, err := s.planReservedAppend(401, base.LastUserSequence+2, true)
	expectReserveRefusal(t, err)
	s.Current.Reserve.Remaining = 0
	_, _, err = s.planReservedAppend(200, base.LastUserSequence+1, true)
	expectReserveRefusal(t, err)
}

func TestReservedLayoutPlansOnlyInitializedHeadroom(t *testing.T) {
	before := format.Frontier{
		ActiveID: 2, ActiveCommittedEndOffset: 100, LastUserSequence: 4, PublicationGeneration: 10,
		Recovery: format.RecoveryLimits{MaxUserSequence: 12, MaxKeyBytes: 32},
		Reserve:  format.PublicationReserve{DataEnd: 8192, BatchBytes: 400, Remaining: 3},
	}
	s := &Store{Config: Config{TargetSegmentBytes: 8192}, Current: before}
	c := before
	c.PublicationGeneration++
	reuse, err := s.planReservedLayout(c)
	if err != nil || reuse != c {
		t.Fatalf("unchanged active did not reuse its extent: %+v, %v", reuse, err)
	}
	c.ActiveID, c.ActiveCommittedEndOffset, c.LastUserSequence = 3, 2896, 6
	next, err := s.planReservedLayout(c)
	if err != nil || next.Reserve.DataEnd != 4096 || next.Reserve.Remaining != before.Reserve.Remaining ||
		next.Reserve.BatchBytes != before.Reserve.BatchBytes || s.Current != before {
		t.Fatalf("transfer did not hold the original count and byte limit: %+v, %v", next, err)
	}
	exceeds := c
	exceeds.ActiveCommittedEndOffset = 6993
	_, err = s.planReservedLayout(exceeds)
	expectReserveRefusal(t, err)
	exceeds = c
	exceeds.LastUserSequence++
	_, err = s.planReservedLayout(exceeds)
	expectReserveRefusal(t, err)
	exceeds = c
	s.Current.PublicationGeneration = math.MaxUint64 - 3
	exceeds.PublicationGeneration = s.Current.PublicationGeneration + 1
	_, err = s.planReservedLayout(exceeds)
	expectReserveRefusal(t, err)
}

func TestReservedMixedGuardsEverySlotAcrossAppendAndLayout(t *testing.T) {
	before := format.Frontier{ActiveID: 1, PublicationGeneration: math.MaxUint64 - 4,
		LastUserSequence: 7, ActiveCommittedEndOffset: 2048,
		Recovery: format.RecoveryLimits{MaxUserSequence: 33, MaxKeyBytes: 320},
		Reserve:  format.PublicationReserve{DataEnd: 4096, BatchBytes: 400, BatchRecords: 8, Remaining: 3}}
	s := &Store{Current: before, Config: Config{TargetSegmentBytes: 4096}}
	// Two ordinary sequences fit; the third would take one explicitly held
	// for a mixed batch. Both direct append and staged/layout admission refuse.
	_, _, err := s.planReservedAppend(400, 10, false)
	expectReserveRefusal(t, err)
	expectReserveRefusal(t, s.CheckReservedLayoutAdvance(10))
	_, _, err = s.planReservedAppend(400, 16, true)
	expectReserveRefusal(t, err)
	_, _, err = s.planReservedAppend(401, 15, true)
	expectReserveRefusal(t, err)
	first, rotate, err := s.planReservedAppend(400, 15, true)
	if err != nil || rotate || first.Reserve.Remaining != 2 || first.Reserve.BatchRecords != 8 {
		t.Fatalf("eight-record append did not preserve the remaining hold: %+v, rotate=%t, %v", first, rotate, err)
	}
	s.Current = first
	ordinary, rotate, err := s.planReservedAppend(400, 17, false)
	if err != nil || rotate || ordinary.Reserve != first.Reserve {
		t.Fatalf("unheld ordinary capacity cannot be used: %+v, rotate=%t, %v", ordinary, rotate, err)
	}
	s.Current = ordinary
	expectReserveRefusal(t, s.CheckReservedLayoutAdvance(17)) // Only the two held generations remain.
	second, rotate, err := s.planReservedAppend(400, 25, true)
	if err != nil || rotate || second.Reserve.Remaining != 1 || second.Reserve.BatchRecords != 8 {
		t.Fatalf("ordinary append lost the second allowance: %+v, rotate=%t, %v", second, rotate, err)
	}
}

func expectReserveRefusal(t *testing.T, err error) {
	t.Helper()
	var fault *Fault
	if !errors.Is(err, ErrPublicationReserve) || !errors.As(err, &fault) || fault.Outcome != publication.NotApplied || fault.Unsafe {
		t.Fatalf("expected definite capacity refusal: %v", err)
	}
}

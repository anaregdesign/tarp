package storage

import (
	"errors"
	"math"
	"testing"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/publication"
)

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
		{"reserved DATA bytes", func(*format.Frontier) {}, 1, 849},
		{"reserved sequences", func(f *format.Frontier) { f.LastUserSequence = 6 }, 1, 200},
		{"reserved generations", func(f *format.Frontier) { f.PublicationGeneration = math.MaxUint64 - 3 }, 1, 200},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := base
			test.limit(&before)
			s := &Store{Current: before}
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
			candidate, err := s.planReservedAppend(400, before.LastUserSequence+2, true)
			if err != nil || candidate.Reserve.Remaining != before.Reserve.Remaining-1 ||
				candidate.ActiveCommittedEndOffset != before.ActiveCommittedEndOffset+400 ||
				candidate.LastUserSequence != before.LastUserSequence+2 ||
				candidate.PublicationGeneration != before.PublicationGeneration+1 || s.Current != before {
				t.Fatalf("fitting reserved batch did not prepare exactly one slot: %+v, %v", candidate, err)
			}
		})
	}

	s := &Store{Current: base}
	if _, err := s.planReservedAppend(848, base.LastUserSequence+2, false); err != nil {
		t.Fatalf("ordinary append using exactly unreserved headroom: %v", err)
	}
	_, err := s.planReservedAppend(401, base.LastUserSequence+2, true)
	expectReserveRefusal(t, err)
	s.Current.Reserve.Remaining = 0
	_, err = s.planReservedAppend(200, base.LastUserSequence+1, true)
	expectReserveRefusal(t, err)
}

func expectReserveRefusal(t *testing.T, err error) {
	t.Helper()
	var fault *Fault
	if !errors.Is(err, ErrPublicationReserve) || !errors.As(err, &fault) || fault.Outcome != publication.NotApplied || fault.Unsafe {
		t.Fatalf("expected definite capacity refusal: %v", err)
	}
}

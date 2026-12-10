package storage

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"path/filepath"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/index/btree"
	"github.com/anaregdesign/tarp/internal/platform"
	"github.com/anaregdesign/tarp/internal/publication"
)

const recoveryArenaName = ".tarp-recovery"

var ErrRecoveryCapacity = platform.ErrRecoveryCapacity
var ErrRecoveryEnrollmentRequired = fmt.Errorf("%w: existing Full enrollment required", ErrRecoveryCapacity)

// RecoveryCapacity bounds capacity-protected B+tree Full recovery. Both
// bounds are required when enabled. A zero value disables the profile.
type RecoveryCapacity struct {
	// MaxUserSequence caps the lifetime number of committed mutations.
	MaxUserSequence uint64
	// MaxKeyBytes caps each selected encoded DATA key, including in history.
	MaxKeyBytes int
}

func (r RecoveryCapacity) Enabled() bool { return r != (RecoveryCapacity{}) }

func (r RecoveryCapacity) limits() format.RecoveryLimits {
	return format.RecoveryLimits{MaxUserSequence: r.MaxUserSequence, MaxKeyBytes: uint64(r.MaxKeyBytes)}
}

// ArenaBytes returns the minimum fully written length of .tarp-recovery.
// Additional capacity must be provided in multiples of 64 KiB.
func (r RecoveryCapacity) ArenaBytes() (int64, error) {
	if !r.Enabled() {
		return 0, nil
	}
	if r.MaxUserSequence == 0 || r.MaxUserSequence > math.MaxInt || r.MaxKeyBytes <= 0 || int64(r.MaxKeyBytes) > math.MaxInt64-replayHeaderBytes {
		return 0, fmt.Errorf("%w: invalid sequence or key limit", ErrRecoveryCapacity)
	}
	n, k := int64(r.MaxUserSequence), int64(r.MaxKeyBytes)
	bulk, ok := btree.BulkScratchBytes(n, k)
	if !ok || n > (math.MaxInt64-bulk)/2/(k+replayHeaderBytes) {
		return 0, fmt.Errorf("%w: scratch size is not representable", ErrRecoveryCapacity)
	}
	// Live input runs partition the history; a merge temporarily duplicates
	// at most that history. Allow one unit of rounding per live stream: the
	// occupied binary levels, current run, merge output, and four bulk files.
	const unit = platform.RecoveryArenaUnit
	bytes := bulk + 2*n*(k+replayHeaderBytes)
	units := (bytes-1)/unit + 1 + int64(bits.Len64(r.MaxUserSequence)+6)
	if units > math.MaxInt64/unit {
		return 0, fmt.Errorf("%w: scratch size is not representable", ErrRecoveryCapacity)
	}
	return units * unit, nil
}

func (s *Store) openRecoveryArena(ctx context.Context, present bool) error {
	r := s.Config.RecoveryCapacity
	if err := s.checkRecoveryLimits(); err != nil {
		return err
	}
	if present != r.Enabled() {
		if present {
			return fmt.Errorf("%w: %s requires Options.RecoveryCapacity", ErrRecoveryCapacity, recoveryArenaName)
		}
		return fmt.Errorf("%w: missing %s", ErrRecoveryCapacity, recoveryArenaName)
	}
	if !present {
		return nil
	}
	if err := r.checkSequence(s.Current.LastUserSequence); err != nil {
		return err
	}
	minimum, err := r.ArenaBytes()
	if err != nil {
		return err
	}
	s.recoveryArena, err = platform.OpenRecoveryArena(ctx, filepath.Join(s.Dir, recoveryArenaName), minimum)
	if err != nil {
		return fmt.Errorf("%w: open %s: %w", ErrRecoveryCapacity, recoveryArenaName, err)
	}
	return nil
}

func (s *Store) ProtectedRecovery() bool { return s.recoveryArena != nil }

func (s *Store) checkRecoveryLimits() error {
	r := s.Current.Recovery
	if r.Enabled() && r != s.Config.RecoveryCapacity.limits() {
		return fault("recovery.capacity", publication.NotApplied, false,
			fmt.Errorf("%w: CURRENT requires MaxUserSequence=%d and MaxKeyBytes=%d", ErrRecoveryCapacity, r.MaxUserSequence, r.MaxKeyBytes))
	}
	return nil
}

func (s *Store) enrollRecovery() error {
	candidate := s.Current
	if !s.ProtectedRecovery() || candidate.Recovery.Enabled() {
		return nil
	}
	if candidate.PublicationGeneration == math.MaxUint64 {
		return fault("recovery.capacity", publication.NotApplied, false,
			fmt.Errorf("%w: no publication generation for enrollment", ErrRecoveryCapacity))
	}
	candidate.PublicationGeneration++
	if err := s.publishFor(candidate, "recovery.enroll."); err != nil {
		return err
	}
	s.EnrolledRecovery = true
	return nil
}

func (s *Store) RecoveryScratch() func() (platform.ScratchFile, error) {
	if s.recoveryArena != nil {
		return s.recoveryArena.OpenScratch
	}
	return nil
}

func (r RecoveryCapacity) checkSequence(sequence uint64) error {
	if r.Enabled() && sequence > r.MaxUserSequence {
		return fault("recovery.capacity", publication.NotApplied, false,
			fmt.Errorf("%w: user sequence %d exceeds %d", ErrRecoveryCapacity, sequence, r.MaxUserSequence))
	}
	return nil
}

func (r RecoveryCapacity) checkKeyBytes(bytes int) error {
	if r.Enabled() && bytes > r.MaxKeyBytes {
		return fault("recovery.capacity", publication.NotApplied, false,
			fmt.Errorf("%w: encoded key uses %d bytes, limit %d", ErrRecoveryCapacity, bytes, r.MaxKeyBytes))
	}
	return nil
}

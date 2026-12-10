package storage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"syscall"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/index/btree"
	"github.com/anaregdesign/tarp/internal/platform"
	"github.com/anaregdesign/tarp/internal/publication"
)

const (
	reservedSelectorName = ".tarp-reserved-current"
	reservedScratchName  = ".tarp-reserved-work"
)

var ErrPublicationReserve = errors.New("tarp: insufficient or unsupported publication reserve")

// PublicationReserve plans a finite allowance in one initialized active log.
type PublicationReserve struct {
	Batches         uint32 // Number of reserved batches.
	BatchBytes      uint32 // Maximum combined encoded DATA bytes per reserved batch.
	BatchRecords    uint32 // Positive opts into mixed batches; zero permits only up to two existing-key Puts.
	ForegroundBytes int64  // Additional DATA bytes for ordinary appends.
}

func reserveRefusal(reason string) error {
	return fault("publication.reserve", publication.NotApplied, false, fmt.Errorf("%w: %s", ErrPublicationReserve, reason))
}

func (s *Store) ReservedPublicationEnabled() bool { return s.reserveEnrolled }

func (s *Store) CheckReserveLayout() error {
	if s.ReservedPublicationEnabled() {
		return reserveRefusal("operation cannot preserve the publication reserve layout")
	}
	return nil
}

// CheckReservedHeadroom verifies the held DATA, sequence and generation
// budgets. The caller owns the writer gate on an enrolled store.
func (s *Store) CheckReservedHeadroom() error { return checkReserveHeadroom(s.Current) }

func checkReserveHeadroom(f format.Frontier) error {
	r := f.Reserve
	if f.ActiveCommittedEndOffset > r.DataEnd ||
		heldPublicationBytes(r) > uint64(r.DataEnd-f.ActiveCommittedEndOffset) {
		return reserveRefusal("would consume reserved active DATA bytes")
	}
	return checkReserveCounters(f)
}

func checkReserveCounters(f format.Frontier) error {
	r := f.Reserve
	if f.LastUserSequence > f.Recovery.MaxUserSequence ||
		uint64(r.Remaining)*uint64(r.RecordLimit()) > f.Recovery.MaxUserSequence-f.LastUserSequence {
		return reserveRefusal("would consume reserved user sequences")
	}
	if uint64(r.Remaining) > math.MaxUint64-f.PublicationGeneration {
		return reserveRefusal("would consume reserved publication generations")
	}
	return nil
}

func heldPublicationBytes(r format.PublicationReserve) uint64 {
	return uint64(r.BatchBytes) * uint64(r.Remaining)
}

// StagedTailBytes is the most padding a staged commit can add to its last log.
func (s *Store) StagedTailBytes() uint64 {
	if !s.ReservedPublicationEnabled() {
		return 0
	}
	return heldPublicationBytes(s.Current.Reserve) + format.ReservedDataBlockBytes - 1
}

// CheckReservedLayoutAdvance checks the two counters before private output.
// With no reserve, the ordinary callers' existing limits apply.
func (s *Store) CheckReservedLayoutAdvance(last uint64) error {
	c := s.Current
	if !c.Reserve.Enabled() {
		return nil
	}
	if c.PublicationGeneration == math.MaxUint64 {
		return reserveRefusal("publication generation exhausted")
	}
	c.PublicationGeneration++
	c.LastUserSequence = last
	return checkReserveCounters(c)
}

func (s *Store) planReservedLayout(c format.Frontier) (format.Frontier, error) {
	prior := s.Current
	if c.Reserve != prior.Reserve || c.Recovery != prior.Recovery ||
		c.LastUserSequence < prior.LastUserSequence || c.PublicationGeneration == 0 ||
		c.PublicationGeneration-1 != prior.PublicationGeneration || c.ActiveCommittedEndOffset < format.SegmentHeaderBytes {
		return format.Frontier{}, reserveRefusal("layout publication changed the reserve or did not advance the generation")
	}
	if err := checkReserveCounters(c); err != nil {
		return format.Frontier{}, err
	}
	if c.ActiveID != prior.ActiveID {
		var err error
		c.Reserve.DataEnd, err = s.reservedLayoutDataEnd(c)
		if err != nil {
			return format.Frontier{}, err
		}
	} else if c.ActiveCommittedEndOffset != prior.ActiveCommittedEndOffset || c.LastUserSequence != prior.LastUserSequence {
		return format.Frontier{}, reserveRefusal("layout publication cannot change a reused active prefix")
	}
	return c, checkReserveHeadroom(c)
}

func (s *Store) reservedLayoutDataEnd(c format.Frontier) (int64, error) {
	const block = format.ReservedDataBlockBytes
	ceiling := s.Config.TargetSegmentBytes / block * block
	room := ceiling - c.ActiveCommittedEndOffset
	hold := heldPublicationBytes(c.Reserve)
	if room < 0 || hold > uint64(room) {
		return 0, reserveRefusal("last candidate DATA cannot fit the reserved tail")
	}
	end := c.ActiveCommittedEndOffset + int64(hold)
	return end + (block-end%block)%block, nil
}

type reservedLayout struct {
	ctx    context.Context
	active *os.File
}

func (s *Store) prepareReservedLayout(ctx context.Context, c format.Frontier, active *os.File, point string) (format.Frontier, error) {
	c, err := s.planReservedLayout(c)
	if err != nil {
		return c, err
	}
	if active.Name() != filepath.Join(s.Dir, DataName(c.UUID, c.ActiveID)) {
		return format.Frontier{}, reserveRefusal("candidate active DATA identity does not match its provision")
	}
	// The directory still owns the two verified selectors and the arenas.
	// Only DATA ownership moves; the previous active extent stays untouched.
	if c.ActiveID == s.Current.ActiveID {
		err = platform.VerifyInitializedFile(ctx, active, c.Reserve.DataEnd)
	} else {
		err = s.fillReservedExtent(ctx, active, c.ActiveCommittedEndOffset, c.Reserve.DataEnd, point)
	}
	if err != nil {
		if !errors.Is(err, syscall.ENOSPC) && !errors.Is(err, syscall.EDQUOT) {
			err = fmt.Errorf("%w: %w", ErrPublicationReserve, err)
		}
		return format.Frontier{}, fault("reserve.layout.data", publication.NotApplied, false, err)
	}
	return c, nil
}

// planReservedAppend reports whether the append needs a new active log.
// Only ordinary appends may transfer the reserve to that new layout.
func (s *Store) planReservedAppend(size int64, last uint64, reserved bool) (format.Frontier, bool, error) {
	c := s.Current
	if last <= c.LastUserSequence {
		return format.Frontier{}, false, reserveRefusal("append must advance user sequence")
	}
	if reserved {
		if !c.Reserve.Enabled() || c.Reserve.Remaining == 0 {
			return format.Frontier{}, false, reserveRefusal("no reserved publications remain")
		}
		if size > int64(c.Reserve.BatchBytes) || last-c.LastUserSequence > uint64(c.Reserve.RecordLimit()) {
			return format.Frontier{}, false, reserveRefusal("batch exceeds the provisioned byte or record limit")
		}
		c.Reserve.Remaining--
	}
	if size <= 0 {
		return format.Frontier{}, false, reserveRefusal("append requires positive encoded DATA bytes")
	}
	if c.PublicationGeneration == math.MaxUint64 {
		return format.Frontier{}, false, reserveRefusal("publication generation exhausted")
	}
	c.LastUserSequence = last
	c.PublicationGeneration++
	if err := checkReserveCounters(c); err != nil {
		return format.Frontier{}, false, err
	}
	room := c.Reserve.DataEnd - c.ActiveCommittedEndOffset
	if size <= room && heldPublicationBytes(c.Reserve) <= uint64(room-size) {
		c.ActiveCommittedEndOffset += size
		return c, false, nil
	}
	if reserved || size > s.Config.TargetSegmentBytes-format.SegmentHeaderBytes {
		return format.Frontier{}, false, reserveRefusal("append does not fit the provisioned active DATA")
	}
	c.ActiveCommittedEndOffset = format.SegmentHeaderBytes + size
	if _, err := s.reservedLayoutDataEnd(c); err != nil {
		return format.Frontier{}, false, err
	}
	return c, true, nil
}

// CheckReservedBatch admits a reserved batch under the writer gate.
func (s *Store) CheckReservedBatch(count int, size int64) error {
	_, _, err := s.planReservedAppend(size, s.Current.LastUserSequence+uint64(count), true)
	return err
}

func reservedScratchBytes(f format.Frontier) (int64, error) {
	r := f.Reserve
	if r.BatchRecords == 0 {
		return btree.ReservedOverwriteScratchBytes, nil
	}
	bytes, ok := btree.ReservedMixedScratchBytes(int64(f.Recovery.MaxUserSequence), int64(f.Recovery.MaxKeyBytes),
		uint64(r.BatchRecords)*uint64(r.Remaining))
	if !ok {
		return 0, reserveRefusal("mixed B+tree workspace or depth bound is not representable")
	}
	return bytes, nil
}

func (s *Store) verifyPublicationReserve(ctx context.Context) error {
	f := s.Current
	if f.Reserve.DataEnd > s.Config.TargetSegmentBytes {
		return reserveRefusal("segment target is smaller than the provisioned active DATA")
	}
	if err := checkReserveHeadroom(f); err != nil {
		return err
	}
	scratch, err := reservedScratchBytes(f)
	if err != nil {
		return err
	}
	if err := platform.VerifyInitializedFile(ctx, s.active, f.Reserve.DataEnd); err != nil {
		return fmt.Errorf("%w: active DATA: %w", ErrPublicationReserve, err)
	}
	for _, name := range []string{"CURRENT", reservedSelectorName} {
		file, err := openRegular(filepath.Join(s.Dir, name), os.O_RDWR)
		if err == nil {
			err = errors.Join(platform.VerifyInitializedFile(ctx, file, format.ReservedFrontierBytes), file.Close())
		}
		if err != nil {
			return fmt.Errorf("%w: %s: %w", ErrPublicationReserve, name, err)
		}
	}
	// Full replay has finished using just its own provision. Extend it for the
	// reserved prefix without moving any of the packed root's mappings.
	if err := s.recoveryArena.Extend(ctx, filepath.Join(s.Dir, reservedScratchName), scratch); err != nil {
		return fmt.Errorf("%w: %s: %w", ErrPublicationReserve, reservedScratchName, err)
	}
	return nil
}

// ProvisionPublicationReserve enrolls a validated, closed Full database under
// directory ownership. New files and an extended tail are unselected until
// the ordinary CURRENT replacement.
func (s *Store) ProvisionPublicationReserve(ctx context.Context, plan PublicationReserve) error {
	c := s.Current
	if !s.ProtectedRecovery() || !c.Recovery.Enabled() || c.Reserve.Enabled() {
		return reserveRefusal("requires an existing Full enrollment without a publication reserve")
	}
	r := format.PublicationReserve{BatchBytes: plan.BatchBytes, Remaining: plan.Batches, BatchRecords: plan.BatchRecords}
	tail := heldPublicationBytes(r)
	room := s.Config.TargetSegmentBytes - c.ActiveCommittedEndOffset
	if plan.Batches == 0 || !r.ValidBatchLimits() ||
		plan.ForegroundBytes < 0 || room < plan.ForegroundBytes || tail > uint64(room-plan.ForegroundBytes) ||
		c.PublicationGeneration == math.MaxUint64 {
		return reserveRefusal("invalid plan or reservation cannot fit this active log")
	}
	end := c.ActiveCommittedEndOffset + int64(tail) + plan.ForegroundBytes
	padding := (format.ReservedDataBlockBytes - end%format.ReservedDataBlockBytes) % format.ReservedDataBlockBytes
	if padding > s.Config.TargetSegmentBytes-end {
		return reserveRefusal("aligned DATA reservation exceeds the segment target")
	}
	c.PublicationGeneration++
	r.DataEnd = end + padding
	c.Reserve = r
	if err := checkReserveHeadroom(c); err != nil {
		return err
	}
	scratch, err := reservedScratchBytes(c)
	if err != nil {
		return err
	}
	if err := s.provisionPublicationFiles(ctx, c, scratch); err != nil {
		return fault("reserve.provision", publication.NotApplied, false, fmt.Errorf("%w: %w", ErrPublicationReserve, err))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.publishFor(c, "reserve.provision.")
}

func (s *Store) provisionPublicationFiles(ctx context.Context, c format.Frontier, scratch int64) error {
	if err := platform.VerifyInitializedFile(ctx, s.active, c.ActiveCommittedEndOffset); err != nil {
		return fmt.Errorf("active DATA: %w", err)
	}
	if err := s.fillReservedExtent(ctx, s.active, c.ActiveCommittedEndOffset, c.Reserve.DataEnd, "reserve.provision.data"); err != nil {
		return err
	}
	file, err := os.OpenFile(filepath.Join(s.Dir, reservedScratchName), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if err := errors.Join(s.fillReservedExtent(ctx, file, 0, scratch, "reserve.provision.work"), file.Close()); err != nil {
		return err
	}
	file, err = os.OpenFile(filepath.Join(s.Dir, reservedSelectorName), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if err := errors.Join(s.fillReservedExtent(ctx, file, 0, format.ReservedFrontierBytes, "reserve.provision.selector"), file.Close()); err != nil {
		return err
	}
	return s.IO.SyncDir(s.Dir, "reserve.provision.files.dirsync")
}

func (s *Store) fillReservedExtent(ctx context.Context, f *os.File, start, end int64, point string) error {
	var zeros [64 << 10]byte
	for off := start; off < end; {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(int64(len(zeros)), end-off)
		if err := s.IO.Write(f, zeros[:n], off, point+".write"); err != nil {
			return err
		}
		off += n
	}
	if err := s.IO.Sync(f, point+".sync"); err != nil {
		return err
	}
	return platform.VerifyInitializedFile(ctx, f, end)
}

func (s *Store) publishReserved(candidate format.Frontier, actor string) error {
	name := filepath.Join(s.Dir, reservedSelectorName)
	f, err := openRegular(name, os.O_RDWR)
	if err != nil {
		return fault("current.open", publication.NotApplied, true, err)
	}
	if err := s.IO.Write(f, format.EncodeFrontier(candidate), 0, actor+"current.write"); err != nil {
		return fault("current.write", publication.NotApplied, true, errors.Join(err, f.Close()))
	}
	if err := errors.Join(s.IO.Sync(f, actor+"current.sync"), f.Close()); err != nil {
		return fault("current.sync", publication.NotApplied, true, err)
	}
	point := actor + "current.exchange"
	if err := s.IO.Check(point + ":before"); err != nil {
		return fault("current.exchange", publication.NotApplied, true, err)
	}
	if err := platform.ExchangeFiles(name, filepath.Join(s.Dir, "CURRENT")); err != nil {
		return fault("current.exchange", publication.Unknown, true, err)
	}
	if err := s.IO.Check(point + ":after"); err != nil {
		return fault("current.exchange", publication.Unknown, true, err)
	}
	// Treat failures in the durability barrier as uncertain, like ordinary
	// CURRENT replacement. Open syncs the directory before reusing the spare.
	if err := s.IO.SyncDir(s.Dir, actor+"current.dirsync"); err != nil {
		return fault("current.dirsync", publication.Unknown, true, err)
	}
	s.Current = candidate
	return nil
}

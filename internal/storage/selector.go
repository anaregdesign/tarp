package storage

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"

	"github.com/anaregdesign/tarp/internal/commitstats"
	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/platform"
	"github.com/anaregdesign/tarp/internal/publication"
)

// An anchored marker is immutable until the next catalog publication. Always
// resolve the required selector. Falling back to the anchor can lose an ACK.
type activeSelection struct {
	anchor format.Frontier
	digest [sha256.Size]byte
}

func resolveMarker(dir string, raw []byte, enabled bool) (format.Frontier, *activeSelection, error) {
	a, anchored, err := format.DecodeMarker(raw, enabled)
	if err != nil || !anchored {
		return a, nil, err
	}
	name := DataName(a.UUID, a.ActiveID)
	fd, err := OpenRegular(filepath.Join(dir, name))
	if err != nil {
		return format.Frontier{}, nil, requiredFileError(name, err)
	}
	var buf [format.SelectorBytes]byte
	n, err := platform.ReadSelector(fd, buf[:])
	if err := errors.Join(err, fd.Close()); err != nil {
		return format.Frontier{}, nil, err
	}
	selected, err := format.DecodeSelector(buf[:n], a)
	if err != nil {
		return format.Frontier{}, nil, err
	}
	return selected.Current, &activeSelection{anchor: a, digest: selected.Digest}, nil
}

// The first write on an ordinary marker installs an unreachable attribute,
// then selects it with the portable two-barrier protocol. Subsequent writes
// start the uncertain window when they attempt to replace that attribute.
func (s *Store) publishSelection(candidate format.Frontier, healthy func() error, attempt *commitstats.Attempt) error {
	if err := healthy(); err != nil {
		return fault("commit.health", publication.NotApplied, true, err)
	}
	replace := s.anchor != nil
	outcome := publication.NotApplied
	if replace {
		outcome = publication.Unknown
	}
	attempt.Begin(commitstats.CurrentPublication)
	var digest [sha256.Size]byte
	s.Segments[candidate.ActiveID].activeDigest.Sum(digest[:0])
	data := format.EncodeSelector(format.Selector{Current: candidate, Digest: digest})
	if err := s.IO.Do("selector.write", func() error {
		s.markerMu.Lock()
		defer s.markerMu.Unlock()
		if err := platform.WriteSelector(s.active, data, replace); err != nil {
			return err
		}
		if s.IO != nil && s.IO.Wrote != nil {
			s.IO.Wrote("selector.write", len(data))
		}
		return nil
	}); err != nil {
		return fault("selector.write", outcome, true, err)
	}
	attempt.Begin(commitstats.DataSync)
	if err := s.IO.Sync(s.active, "data.sync"); err != nil {
		return fault("data.sync", outcome, true, err)
	}
	if replace {
		// Health can change concurrently during the sync. Once it succeeds,
		// only a committed outcome is possible for this group.
		s.Current = candidate
		return nil
	}
	if err := healthy(); err != nil {
		return fault("commit.health", publication.NotApplied, true, err)
	}
	attempt.Begin(commitstats.CurrentPublication)
	return s.publishMarker(candidate, "", true)
}

func selectedName(current format.Frontier, anchor *format.Frontier) string {
	if anchor != nil {
		return markerEncoding.EncodeToString(format.EncodeAnchor(*anchor))
	}
	return markerName(current)
}

// Reopen can observe a replacement retained only by the page cache. Before
// cleanup or another append, make the selected DATA and end durable together.
func (s *Store) syncSelection(active *os.File) error {
	if s.anchor == nil {
		return nil
	}
	return s.IO.Sync(active, "recover.selector.sync")
}

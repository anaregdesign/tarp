package storage

import (
	"context"
	"errors"
	"io"
)

type pacedScrub struct {
	io.ReaderAt
	yield func() error
}

func (p pacedScrub) ReadAt(buf []byte, off int64) (int, error) {
	if off%(1<<20) == 0 {
		if err := p.yield(); err != nil {
			return 0, err
		}
	}
	return p.ReaderAt.ReadAt(buf, off)
}

// Scrub checks a pinned cut against its trusted digests, including any
// overwritten values. Active DATA can grow or seal while the reader runs.
// A repaired inode must pass a fresh digest check of the same extent.
func (s *Store) Scrub(ctx context.Context, c *Capture, yield func() error) error {
	for _, src := range c.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		entry := src.Entry
		active := entry.ID == c.Current.ActiveID
		if active {
			entry.DataFileDigest = c.activeDigest
		}
		err := s.RetryMaintenance(ctx, []CapturedSegment{src}, func() error {
			if err := s.IO.Check("scrub.read:before"); err != nil {
				return err
			}
			f, _, _, err := openSelected(src.Segment.Path, c.Current.UUID, entry, active)
			if err != nil {
				return selectedReadFailure(entry.ID, err)
			}
			var input io.ReaderAt = f
			if yield != nil {
				input = pacedScrub{f, yield}
			}
			err = verifySelectedDigest(ctx, input, entry)
			return errors.Join(selectedReadFailure(entry.ID, err), f.Close())
		}, nil)
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

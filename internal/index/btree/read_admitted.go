package btree

import (
	"context"
	"os"
)

// keyLocation keeps no page bytes alive while an admission callback runs.
// The view pins the root, so a selected slot can be reopened by page ID.
type keyLocation struct {
	page  uint64
	slot  int
	bytes int
}

func (c *cursor) nextKeyLocation(s *pager, lower, upper string) (keyLocation, error) {
	p, err := c.leaf(s, lower)
	if err != nil || p == nil {
		return keyLocation{}, err
	}
	f := &c.stack[len(c.stack)-1]
	loc, err := locateRangeKey(p, s, f.id, f.pos, upper, false)
	if loc.page == 0 || err != nil {
		return loc, err
	}
	f.pos++
	if f.pos == p.count() {
		c.stack = c.stack[:len(c.stack)-1]
	}
	return loc, nil
}

func (c *reverseCursor) nextKeyLocation(s *pager, lower, upper string) (keyLocation, error) {
	p, err := c.leaf(s, upper)
	if err != nil || p == nil {
		return keyLocation{}, err
	}
	f := &c.stack[len(c.stack)-1]
	loc, err := locateRangeKey(p, s, f.id, f.pos, lower, true)
	if loc.page == 0 || err != nil {
		return loc, err
	}
	f.pos--
	if f.pos < 0 {
		c.stack = c.stack[:len(c.stack)-1]
	}
	return loc, nil
}

func locateRangeKey(p *page, s *pager, pageID uint64, slot int, bound string, reverse bool) (keyLocation, error) {
	raw, err := p.raw(slot)
	if err != nil {
		return keyLocation{}, err
	}
	if bound != "" {
		cmp, err := raw.compare(s, bound)
		if err != nil || reverse && cmp < 0 || !reverse && cmp >= 0 {
			return keyLocation{}, err
		}
	}
	return keyLocation{page: pageID, slot: slot, bytes: int(raw.length)}, nil
}

// RangeKeysWithAdmission walks one slot at a time. Just the location and
// validated width survive between the index read and the admission callback.
func (v *view) RangeKeysWithAdmission(
	ctx context.Context, lower, upper string, reverse bool, admit func(int) error, yield func([]byte) bool,
) error {
	if v.root == 0 || upper != "" && lower >= upper {
		if !v.valid() {
			return os.ErrClosed
		}
		return ctx.Err()
	}
	var next func(*pager) (keyLocation, error)
	if reverse {
		c := reverseCursor{stack: []reverseFrame{{id: v.root}}, seekingUpper: upper != ""}
		next = func(p *pager) (keyLocation, error) { return c.nextKeyLocation(p, lower, upper) }
	} else {
		c := cursor{stack: []frame{{id: v.root}}}
		next = func(p *pager) (keyLocation, error) {
			loc, err := c.nextKeyLocation(p, lower, upper)
			lower = ""
			return loc, err
		}
	}
	for {
		if err := v.beginReadContext(ctx); err != nil {
			return err
		}
		loc, err := next(v.tree.p)
		v.tree.reads.release()
		if err != nil || loc.page == 0 {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := admit(loc.bytes); err != nil {
			return err
		}
		key, err := v.copyRangeKey(ctx, loc)
		if err != nil {
			return err
		}
		if !yield(key) {
			return nil
		}
	}
}

func (v *view) copyRangeKey(ctx context.Context, loc keyLocation) ([]byte, error) {
	if err := v.beginReadContext(ctx); err != nil {
		return nil, err
	}
	defer v.tree.reads.release()
	pager := v.tree.p
	p, err := pager.read(loc.page)
	if err != nil {
		return nil, err
	}
	if p[4] != leaf || loc.slot < 0 || loc.slot >= p.count() {
		return nil, errPage
	}
	raw, err := p.raw(loc.slot)
	if err != nil || raw.length != uint64(loc.bytes) {
		return nil, errPage
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	value := make([]byte, loc.bytes)
	at := copy(value, raw.sharedKeyPrefix)
	at += copy(value[at:], raw.suffix)
	stream := keyStream{tail: raw.tail, remaining: raw.length - uint64(at), read: pager.read}
	for at < len(value) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		part, err := stream.bytes()
		if err != nil {
			return nil, err
		}
		at += copy(value[at:], part)
		stream.data = nil
	}
	return value, nil
}

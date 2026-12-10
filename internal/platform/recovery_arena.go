package platform

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync"
)

const RecoveryArenaUnit int64 = 64 << 10

var ErrRecoveryCapacity = errors.New("tarp: insufficient protected recovery capacity")

// RecoveryArena suballocates a fully written file without extending it,
// truncating it, or adding an inode. Mappings never survive the owning handle.
type RecoveryArena struct {
	file, extra     *os.File
	size, extraFrom int64
	mu              sync.Mutex
	next            int64
	free            []int64
}

func (a *RecoveryArena) OpenScratch() (ScratchFile, error) {
	return &arenaFile{arena: a, blocks: make(map[int64]int64)}, nil
}

// Extend adds a separate provision without moving any existing mappings.
// The owner calls it before exposing the arena to concurrent users.
func (a *RecoveryArena) Extend(ctx context.Context, path string, minimum int64) error {
	extra, err := OpenRecoveryArena(ctx, path, minimum)
	if err != nil {
		return err
	}
	if a.extra != nil || extra.size > math.MaxInt64-a.size {
		return errors.Join(invalidArena("combined arena size is not representable"), extra.Close())
	}
	a.extra, a.extraFrom = extra.file, a.size
	a.size += extra.size
	return nil
}

func (a *RecoveryArena) diskOffset(at int64) (*os.File, int64) {
	if a.extra != nil && at >= a.extraFrom {
		return a.extra, at - a.extraFrom
	}
	return a.file, at
}

func (a *RecoveryArena) Close() error {
	err := a.file.Close()
	if a.extra != nil {
		err = errors.Join(err, a.extra.Close())
	}
	return err
}

func (a *RecoveryArena) take() (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if n := len(a.free); n > 0 {
		offset := a.free[n-1]
		a.free = a.free[:n-1]
		return offset, nil
	}
	if a.next == a.size {
		return 0, ErrRecoveryCapacity
	}
	offset := a.next
	a.next += RecoveryArenaUnit
	return offset, nil
}

type arenaFile struct {
	arena        *RecoveryArena
	mu           sync.Mutex
	size, cursor int64
	blocks       map[int64]int64
}

func (f *arenaFile) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.blocks == nil {
		return 0, os.ErrClosed
	}
	if off < 0 {
		return 0, os.ErrInvalid
	}
	want := len(p)
	p = p[:min(int64(want), max(0, f.size-off))]
	var n int
	for len(p) != 0 {
		block, within := off/RecoveryArenaUnit, off%RecoveryArenaUnit
		part := p[:min(int64(len(p)), RecoveryArenaUnit-within)]
		if at, present := f.blocks[block]; present {
			disk, pos := f.arena.diskOffset(at)
			got, err := disk.ReadAt(part, pos+within)
			if err != nil {
				return n + got, err
			}
		} else {
			clear(part)
		}
		off, n, p = off+int64(len(part)), n+len(part), p[len(part):]
	}
	if n < want {
		return n, io.EOF
	}
	return n, nil
}

func (f *arenaFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, err := f.writeAt(p, f.cursor)
	f.cursor += int64(n)
	return n, err
}

func (f *arenaFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.writeAt(p, off)
}

var arenaZeros [RecoveryArenaUnit]byte

func (f *arenaFile) writeAt(p []byte, off int64) (int, error) {
	if f.blocks == nil {
		return 0, os.ErrClosed
	}
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if off > f.arena.size-int64(len(p)) {
		return 0, ErrRecoveryCapacity
	}
	var n int
	for len(p) != 0 {
		block, within := off/RecoveryArenaUnit, off%RecoveryArenaUnit
		part := p[:min(int64(len(p)), RecoveryArenaUnit-within)]
		at, present := f.blocks[block]
		if !present {
			var err error
			at, err = f.arena.take()
			if err != nil {
				return n, err
			}
			// Unwritten bytes of a logical file must not expose prior scratch.
			if int64(len(part)) < RecoveryArenaUnit {
				disk, pos := f.arena.diskOffset(at)
				if _, err := disk.WriteAt(arenaZeros[:], pos); err != nil {
					f.arena.mu.Lock()
					f.arena.free = append(f.arena.free, at)
					f.arena.mu.Unlock()
					return n, err
				}
			}
			f.blocks[block] = at
		}
		disk, pos := f.arena.diskOffset(at)
		got, err := disk.WriteAt(part, pos+within)
		n += got
		f.size = max(f.size, off+int64(got))
		if err != nil {
			return n, err
		}
		off, p = off+int64(got), p[got:]
	}
	return n, nil
}

func (f *arenaFile) Truncate(size int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.blocks == nil {
		return os.ErrClosed
	}
	if size < 0 {
		return os.ErrInvalid
	}
	if size > f.arena.size {
		return ErrRecoveryCapacity
	}
	if size < f.size {
		block, within := size/RecoveryArenaUnit, size%RecoveryArenaUnit
		if at, present := f.blocks[block]; present && within != 0 {
			disk, pos := f.arena.diskOffset(at)
			if _, err := disk.WriteAt(arenaZeros[within:], pos+within); err != nil {
				return err
			}
		}
		f.release(block, within != 0)
	}
	f.size = size
	return nil
}

func (f *arenaFile) release(block int64, keepBoundary bool) {
	f.arena.mu.Lock()
	defer f.arena.mu.Unlock()
	for i, at := range f.blocks {
		if i > block || i == block && !keepBoundary {
			f.arena.free = append(f.arena.free, at)
			delete(f.blocks, i)
		}
	}
}

func (f *arenaFile) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.release(0, false)
	f.blocks = nil
	return nil
}

func invalidArena(reason string) error {
	return fmt.Errorf("%w: %s", ErrRecoveryCapacity, reason)
}

//go:build linux && (amd64 || arm64)

package platform

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"unsafe"
)

const (
	ext4Magic      = 0xef53
	fsIOCFiemap    = 0xc020660b // _IOWR('f', 11, struct fiemap) on Linux amd64 and arm64.
	fiemapLast     = 1
	renameExchange = 2
)

type fiemapExtent struct {
	logical, physical, length uint64
	reserved64                [2]uint64
	flags                     uint32
	reserved                  [3]uint32
}

type fiemap struct {
	start, length             uint64
	flags, mapped, count, pad uint32
	extents                   [32]fiemapExtent
}

func OpenRecoveryArena(ctx context.Context, path string, minimum int64) (_ *RecoveryArena, result error) {
	f, err := os.OpenFile(path, os.O_RDWR|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer func() {
		if result != nil {
			result = errors.Join(result, f.Close())
		}
	}()
	size, err := privateExt4File(f)
	if err != nil {
		return nil, err
	}
	if size < minimum || size%RecoveryArenaUnit != 0 {
		return nil, fmt.Errorf("%w: arena length %d; need at least %d bytes in %d-byte units", ErrRecoveryCapacity, size, minimum, RecoveryArenaUnit)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) {
			err = errors.Join(ErrLocked, err)
		}
		return nil, &os.PathError{Op: "flock", Path: path, Err: err}
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	if err := checkWrittenExtents(ctx, f, uint64(size)); err != nil {
		return nil, err
	}
	return &RecoveryArena{file: f, size: size}, nil
}

func privateExt4File(f *os.File) (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Sys().(*syscall.Stat_t).Nlink != 1 {
		return 0, invalidArena("file must be a private regular file with one link")
	}
	parent, err := os.Stat(filepath.Dir(f.Name()))
	if err != nil {
		return 0, err
	}
	if st.Sys().(*syscall.Stat_t).Dev != parent.Sys().(*syscall.Stat_t).Dev {
		return 0, invalidArena("file must be on the database filesystem")
	}
	var fs syscall.Statfs_t
	if err := syscall.Fstatfs(int(f.Fd()), &fs); err != nil {
		return 0, err
	}
	if fs.Type != ext4Magic || fs.Bsize != 4096 || fs.Frsize != 4096 {
		return 0, fmt.Errorf("%w: protected capacity requires local ext4 with 4096-byte blocks", ErrUnsupported)
	}
	return st.Size(), nil
}

// VerifyInitializedFile checks a writable provision under directory ownership.
func VerifyInitializedFile(ctx context.Context, f *os.File, length int64) error {
	size, err := privateExt4File(f)
	if err != nil {
		return err
	}
	if size != length || length <= 0 {
		return invalidArena("wrong initialized file length")
	}
	return checkWrittenExtents(ctx, f, uint64(length))
}

func ExchangeFiles(a, b string) error {
	return renameWithFlag(a, b, renameExchange, "rename-exchange")
}

// FIEMAP distinguishes initialized extents from cached zeros in unwritten
// extents (which SEEK_HOLE cannot always distinguish).
func checkWrittenExtents(ctx context.Context, file *os.File, size uint64) error {
	for start := uint64(0); start < size; {
		if err := ctx.Err(); err != nil {
			return err
		}
		m := fiemap{start: start, length: size - start, count: uint32(len(fiemap{}.extents))}
		_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, file.Fd(), fsIOCFiemap, uintptr(unsafe.Pointer(&m)))
		if errno != 0 {
			return &os.PathError{Op: "fiemap", Path: file.Name(), Err: errno}
		}
		if m.mapped == 0 || m.mapped > m.count {
			return invalidArena("arena has a hole")
		}
		for _, e := range m.extents[:m.mapped] {
			if e.logical != start || e.length == 0 || e.flags&^fiemapLast != 0 {
				return invalidArena("arena is not fully mapped to initialized, private extents")
			}
			start += min(size-start, e.length)
		}
	}
	return nil
}

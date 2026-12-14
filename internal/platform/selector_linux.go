//go:build tarpsinglesync && (amd64 || arm64)

package platform

import (
	"errors"
	"os"
	"syscall"
	"unsafe"
)

// OrderedSelector requires an explicit deployment assertion. Availability of
// fsetxattr does not establish ordering under power loss.
func OrderedSelector() bool {
	return os.Getenv("TARP_SINGLE_SYNC_MEDIA") == "ordered-xattr"
}

const selectorName = "user.tarp.frontier"

func ReadSelector(f *os.File, dst []byte) (int, error) {
	n, err := selectorIO(f, syscall.SYS_FGETXATTR, dst, 0)
	if errors.Is(err, syscall.ENODATA) || errors.Is(err, syscall.ERANGE) {
		// Missing and oversized selectors both fail the exact-size check.
		return 0, nil
	}
	return n, err
}

func WriteSelector(f *os.File, data []byte, replace bool) error {
	const xattrReplace = 2
	var flags uintptr
	if replace {
		flags = xattrReplace
	}
	_, err := selectorIO(f, syscall.SYS_FSETXATTR, data, flags)
	return err
}

// Use the descriptor synced by the caller even across a path change.
func selectorIO(f *os.File, op uintptr, data []byte, flags uintptr) (int, error) {
	name, err := syscall.BytePtrFromString(selectorName)
	if err != nil {
		return 0, err
	}
	conn, err := f.SyscallConn()
	if err != nil {
		return 0, err
	}
	var n uintptr
	var errno syscall.Errno
	if err := conn.Control(func(fd uintptr) {
		n, _, errno = syscall.Syscall6(op, fd, uintptr(unsafe.Pointer(name)),
			uintptr(unsafe.Pointer(unsafe.SliceData(data))), uintptr(len(data)), flags, 0)
	}); err != nil {
		return 0, err
	}
	if errno != 0 {
		return 0, os.NewSyscallError("active DATA xattr", errno)
	}
	return int(n), nil
}

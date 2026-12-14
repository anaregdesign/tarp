//go:build !linux || !tarpsinglesync || (!amd64 && !arm64)

package platform

import (
	"errors"
	"os"
)

func OrderedSelector() bool                      { return false }
func ReadSelector(*os.File, []byte) (int, error) { return 0, errors.ErrUnsupported }
func WriteSelector(*os.File, []byte, bool) error { return errors.ErrUnsupported }

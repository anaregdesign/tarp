//go:build !linux || (!amd64 && !arm64)

package platform

import (
	"context"
	"fmt"
	"os"
)

func OpenRecoveryArena(context.Context, string, int64) (*RecoveryArena, error) {
	return nil, fmt.Errorf("%w: protected recovery requires Linux amd64 or arm64", ErrUnsupported)
}

func VerifyInitializedFile(context.Context, *os.File, int64) error { return ErrUnsupported }

func ExchangeFiles(string, string) error { return ErrUnsupported }

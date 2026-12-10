//go:build !linux || (!amd64 && !arm64)

package platform

import (
	"context"
	"fmt"
)

func OpenRecoveryArena(context.Context, string, int64) (*RecoveryArena, error) {
	return nil, fmt.Errorf("%w: protected recovery requires Linux amd64 or arm64", ErrUnsupported)
}

package tarp

import (
	"context"

	"github.com/anaregdesign/tarp/internal/engine"
)

// Scrub checks the digests of the DATA selected at one committed cut, including
// overwritten records and the captured active log prefix. It bypasses caches
// and retries correctable sealed DATA damage through PARITY. A concurrent
// scrub returns [ErrBusy]. Cancellation releases the file pins. Open with
// [Full] for complete startup validation, including catalog selection, and
// use [VerifyBackup] to validate a standalone backup.
func (db *DB) Scrub(ctx context.Context) error { return (*engine.DB)(db).Scrub(ctx) }

// Scrub checks the underlying DATA without invoking application codecs.
func (db *TypedDB[K, V]) Scrub(ctx context.Context) error { return db.core.Scrub(ctx) }

package tarp

import (
	"context"
	"fmt"
	"iter"

	"github.com/anaregdesign/tarp/internal/engine"
)

// CreateSorted creates and opens a new [IndexBTree] database at dir from a
// single-pass stream of entries in strictly increasing encoded-key order.
//
// Destination dir must not exist and its parent directory must already exist.
// A destination collision matches fs.ErrExist with outcome [NotApplied].
// Keys and values may be reused by the caller after each yield returns.
//
// CreateSorted writes sequential snapshot DATA segments and builds the B+tree
// index bottom-up in bounded working memory without an intermediate input spool
// or entry-count cap, supporting multi-GiB, multi-million-entry checkpoints up
// to [MaxStagedApplyBytes] of encoded records and [Options.MaxRecordBytes] per
// record. If entries yields an error, violates strict key ordering or size
// limits, or ctx is canceled before publication, the staging directory is
// removed and dir remains unpublished with outcome [NotApplied].
func CreateSorted(ctx context.Context, dir string, opts Options, entries iter.Seq2[Entry, error]) (*DB, error) {
	db, err := engine.CreateSorted(ctx, dir, engine.Options(opts), entries)
	return (*DB)(db), err
}

// CreateSortedTyped creates and opens a new [TypedDB] from a stream of entries
// whose encoded keys are in strictly increasing byte order.
func CreateSortedTyped[K, V any](
	ctx context.Context, dir string, opts Options,
	keyCodec Codec[K], valueCodec Codec[V],
	entries iter.Seq2[TypedEntry[K, V], error],
) (*TypedDB[K, V], error) {
	if err := checkCodecs(keyCodec, valueCodec); err != nil {
		return nil, err
	}
	var encoded iter.Seq2[Entry, error]
	if entries != nil {
		encoded = func(yield func(Entry, error) bool) {
			for item, err := range entries {
				if err != nil {
					yield(Entry{}, err)
					return
				}
				k, err := keyCodec.Encode(item.Key)
				if err != nil {
					yield(Entry{}, fmt.Errorf("tarp: encode key: %w", err))
					return
				}
				v, err := valueCodec.Encode(item.Value)
				if err != nil {
					yield(Entry{}, fmt.Errorf("tarp: encode value: %w", err))
					return
				}
				if !yield(Entry{Key: k, Value: v}, nil) {
					return
				}
			}
		}
	}
	core, err := CreateSorted(ctx, dir, opts, encoded)
	if err != nil {
		return nil, err
	}
	return &TypedDB[K, V]{View[K, V]{core, keyCodec, valueCodec}}, nil
}

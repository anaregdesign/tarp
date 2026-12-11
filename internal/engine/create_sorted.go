package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/anaregdesign/tarp/internal/entrysize"
	"github.com/anaregdesign/tarp/internal/storage"
)

const createSortedOp = "create sorted"

type createSortedInputError struct {
	err error
}

func (e *createSortedInputError) Error() string { return e.err.Error() }
func (e *createSortedInputError) Unwrap() error { return e.err }

// CreateSorted creates a new IndexBTree database at dir from a single-pass
// strictly increasing stream of encoded key-value entries.
func CreateSorted(ctx context.Context, dir string, opts Options, entries iter.Seq2[Entry, error]) (*DB, error) {
	return CreateSortedWithHooks(ctx, dir, opts, entries, nil, nil)
}

// CreateSortedWithIO attaches storage event hooks to CreateSorted and the returned DB.
func CreateSortedWithIO(ctx context.Context, dir string, opts Options, entries iter.Seq2[Entry, error], fs *storage.IO) (*DB, error) {
	return CreateSortedWithHooks(ctx, dir, opts, entries, fs, nil)
}

// CreateSortedWithHooks attaches engine and storage hooks to CreateSorted and the returned DB.
func CreateSortedWithHooks(
	ctx context.Context, dir string, opts Options, entries iter.Seq2[Entry, error],
	fs *storage.IO, hooks *Hooks,
) (*DB, error) {
	if ctx == nil {
		return nil, validContextError(createSortedOp)
	}
	if err := ctx.Err(); err != nil {
		return nil, operationError(createSortedOp, "context", err)
	}
	normalized, err := opts.normalized()
	if err != nil {
		var opErr *OpError
		if errors.As(err, &opErr) {
			opErr.Operation = createSortedOp
		}
		return nil, err
	}
	opts = normalized
	if opts.IndexMode != IndexBTree {
		return nil, operationError(createSortedOp, "options", fmt.Errorf("%w: CreateSorted requires IndexBTree", ErrInvalidOptions))
	}
	if opts.RecoveryCapacity.Enabled() {
		return nil, operationError(createSortedOp, "options", fmt.Errorf("%w: CreateSorted does not enroll RecoveryCapacity", ErrInvalidOptions))
	}

	cfg := storage.Config{
		MaxRecordBytes:     opts.MaxRecordBytes,
		TargetSegmentBytes: opts.TargetSegmentBytes,
		Handles:            opts.ReadFileHandles,
		IndexedOpen:        opts.OpenValidation == Indexed,
	}
	img, err := storage.CreateSorted(ctx, dir, cfg, opts.BTreeMemoryBudgetBytes, fs, func(emit func(key, value []byte) error) error {
		if entries == nil {
			return nil
		}
		var (
			prevKey    []byte
			hasPrev    bool
			totalBytes uint64
		)
		for entry, iterErr := range entries {
			if iterErr != nil {
				return &createSortedInputError{err: iterErr}
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return &createSortedInputError{err: ctxErr}
			}
			if len(entry.Key) == 0 {
				return &createSortedInputError{err: ErrEmptyKey}
			}
			keyBytes, valueBytes := uint64(len(entry.Key)), uint64(len(entry.Value))
			if limitErr := opts.checkEntryLimits(keyBytes, valueBytes); limitErr != nil {
				return &createSortedInputError{err: limitErr}
			}
			if hasPrev && bytes.Compare(prevKey, entry.Key) >= 0 {
				return &createSortedInputError{err: fmt.Errorf("%w: keys must be in strictly increasing order", ErrInvalidOptions)}
			}
			recBytes := entrysize.RecordBytes(keyBytes, valueBytes)
			if recBytes > MaxStagedApplyBytes-totalBytes {
				return &createSortedInputError{err: fmt.Errorf("%w: sorted stream exceeds %d bytes", ErrTooLarge, uint64(MaxStagedApplyBytes))}
			}
			totalBytes += recBytes
			prevKey = append(prevKey[:0], entry.Key...)
			hasPrev = true
			if err := emit(entry.Key, entry.Value); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		var inputErr *createSortedInputError
		if errors.As(err, &inputErr) {
			return nil, &OpError{Operation: createSortedOp, Phase: "input", Outcome: NotApplied, Err: publicCause(inputErr.err)}
		}
		return nil, operationError(createSortedOp, "build", err)
	}

	openOpts := opts
	openOpts.OpenValidation = Indexed
	openCtx := context.WithoutCancel(ctx)
	s, keys, err := openStore(openCtx, img.Dir, openOpts, true, fs, false)
	if err != nil {
		return nil, &OpError{Operation: createSortedOp, Phase: "open", Outcome: Committed, Err: publicCause(err)}
	}
	s.Config.IndexedOpen = opts.OpenValidation == Indexed
	img.InstallInto(s)
	vc, err := openValueCache(opts)
	if err != nil {
		_ = keys.Close()
		_ = s.Close()
		return nil, &OpError{Operation: createSortedOp, Phase: "open", Outcome: Committed, Err: publicCause(err)}
	}
	db := newOpenedDB(opts, s, keys, vc, hooks)
	db.startMaintenance()
	return db, nil
}

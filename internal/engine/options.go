package engine

import (
	"fmt"
	"math"

	"github.com/anaregdesign/tarp/internal/entrysize"
	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/storage"
)

// IndexMode selects a derived key index for this open handle.
type IndexMode uint8

const (
	IndexBTree IndexMode = iota
	IndexMemory
)

const (
	defaultBTreeMemoryBudgetBytes       = 128 << 20
	defaultPooledBTreeMemoryBudgetBytes = 8 << 20
)

// OpenValidation selects when DATA records covered by an index checkpoint are checked.
type OpenValidation uint8

const (
	Full OpenValidation = iota
	Indexed
)

// Options uses zero for each default, never to disable syncing.
// MaxRecordBytes bounds encoded records; value-cache budgets bound cached entries.
type Options struct {
	IndexMode              IndexMode
	OpenValidation         OpenValidation
	BTreeMemoryBudgetBytes int64
	ValueCacheBudgetBytes  int64
	MaxRecordBytes         int64
	// TargetSegmentBytes sets the target for each new log or snapshot segment.
	// It also caps the input to small-segment repacking.
	// Zero selects 256 MiB. The target grows to fit a header and one maximum record.
	TargetSegmentBytes int64
	ReadFileHandles    int
	// BatchGetReadConcurrency limits concurrent DATA reads across BatchGet calls
	// on this DB. Zero selects 16. One runs the reads serially.
	BatchGetReadConcurrency int
	// MaxBatchGetValueBytes limits encoded value bytes returned by one BatchGet.
	// Each occurrence of a found key counts. Zero selects 64 MiB.
	MaxBatchGetValueBytes int64
	CommitTelemetry       bool
	RecoveryCapacity      storage.RecoveryCapacity
	CachePool             *CachePool
}

// RestoreLimits bounds the encoded size of each live record in a restored image.
// Zero selects the same default as Open.
type RestoreLimits struct {
	MaxRecordBytes int64
}

// RestoreLimits returns the settings used to verify a restored image.
func (o Options) RestoreLimits() RestoreLimits {
	return RestoreLimits{MaxRecordBytes: o.MaxRecordBytes}
}

func (l RestoreLimits) normalized() (RestoreLimits, error) {
	if l.MaxRecordBytes == 0 {
		l.MaxRecordBytes = 1 << 20
	}
	if l.MaxRecordBytes < format.RecordHeaderBytes+1 || l.MaxRecordBytes > math.MaxInt64-format.SegmentHeaderBytes {
		return l, fmt.Errorf("%w: invalid maximum record size", ErrInvalidOptions)
	}
	return l, nil
}

func (o Options) normalized() (Options, error) {
	if o.CachePool != nil {
		if o.CachePool.pool == nil {
			return o, fmt.Errorf("%w: uninitialized CachePool", ErrInvalidOptions)
		}
		if o.CachePool.pool.IsClosed() {
			return o, ErrClosed
		}
	}
	if o.OpenValidation > Indexed {
		return o, fmt.Errorf("%w: unknown open validation %d", ErrInvalidOptions, o.OpenValidation)
	}
	if o.RecoveryCapacity.Enabled() {
		if o.OpenValidation != Full || o.IndexMode != IndexBTree {
			return o, fmt.Errorf("%w: RecoveryCapacity requires Full and IndexBTree", ErrInvalidOptions)
		}
		if _, err := o.RecoveryCapacity.ArenaBytes(); err != nil {
			return o, fmt.Errorf("%w: %w", ErrInvalidOptions, err)
		}
	}
	switch o.IndexMode {
	case IndexMemory:
		if o.BTreeMemoryBudgetBytes != 0 {
			return o, fmt.Errorf("%w: BTreeMemoryBudgetBytes requires B+tree mode", ErrInvalidOptions)
		}
	case IndexBTree:
		if o.BTreeMemoryBudgetBytes == 0 {
			if o.CachePool != nil {
				o.BTreeMemoryBudgetBytes = defaultPooledBTreeMemoryBudgetBytes
			} else {
				o.BTreeMemoryBudgetBytes = defaultBTreeMemoryBudgetBytes
			}
		}
		if o.BTreeMemoryBudgetBytes < 1<<20 {
			return o, fmt.Errorf("%w: BTreeMemoryBudgetBytes must be at least 1 MiB", ErrInvalidOptions)
		}
	default:
		return o, fmt.Errorf("%w: unknown index mode %d", ErrInvalidOptions, o.IndexMode)
	}
	if o.ValueCacheBudgetBytes < 0 || o.ReadFileHandles < 0 || o.TargetSegmentBytes < 0 || o.BatchGetReadConcurrency < 0 || o.MaxBatchGetValueBytes < 0 {
		return o, fmt.Errorf("%w: negative setting", ErrInvalidOptions)
	}
	if o.CachePool == nil {
		if o.ValueCacheBudgetBytes == 0 {
			o.ValueCacheBudgetBytes = 128 << 20
		}
		if o.ValueCacheBudgetBytes < entrysize.CacheMetadataBytes+1 {
			return o, fmt.Errorf("%w: invalid value cache budget", ErrInvalidOptions)
		}
	}
	limits, err := o.RestoreLimits().normalized()
	if err != nil {
		return o, err
	}
	o.MaxRecordBytes = limits.MaxRecordBytes
	if o.ReadFileHandles == 0 {
		o.ReadFileHandles = 256
	}
	if o.BatchGetReadConcurrency == 0 {
		o.BatchGetReadConcurrency = 16
	}
	if o.MaxBatchGetValueBytes == 0 {
		o.MaxBatchGetValueBytes = 64 << 20
	}
	if o.TargetSegmentBytes == 0 {
		o.TargetSegmentBytes = 256 << 20
	}
	o.TargetSegmentBytes = max(o.TargetSegmentBytes, o.MaxRecordBytes+format.SegmentHeaderBytes)
	return o, nil
}

func (o Options) checkSize(key, value uint64) error {
	if key == 0 {
		return ErrEmptyKey
	}
	if err := o.checkEntryLimits(key, value); err != nil {
		return err
	}
	return nil
}

func (o Options) checkEntryLimits(key, value uint64) *SizeError {
	var recordBytes uint64
	overflow := !entrysize.Representable(key, value)
	if !overflow {
		recordBytes = entrysize.RecordBytes(key, value)
		if recordBytes <= uint64(o.MaxRecordBytes) && recordBytes <= math.MaxInt {
			return nil
		}
	}
	return &SizeError{
		KeyBytes: key, ValueBytes: value, RecordBytes: recordBytes,
		MaxRecordBytes: o.MaxRecordBytes, Overflow: overflow,
	}
}

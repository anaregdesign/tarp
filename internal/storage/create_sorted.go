package storage

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"math"
	"os"
	"path/filepath"

	"github.com/anaregdesign/tarp/internal/entrysize"
	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/index"
	"github.com/anaregdesign/tarp/internal/index/btree"
	"github.com/anaregdesign/tarp/internal/publication"
)

// CreatedSortedImage records verified ordered snapshot metadata for a newly
// published sorted database so the opening Store need not rescan its base.
type CreatedSortedImage struct {
	Dir    string
	ranges map[uint64]*snapshotRange
	fences fenceCache
}

// InstallInto attaches pre-verified snapshot bounds and creation recovery info
// onto the Store that just opened this newly published directory.
func (img *CreatedSortedImage) InstallInto(s *Store) {
	for id, rng := range img.ranges {
		if seg, ok := s.Segments[id]; ok {
			seg.snapshotRange = rng
		}
	}
	s.fences = img.fences
	s.orderedSnapshot = true
	s.Created = true
	s.recoveryInfo = RecoveryInfo{
		Path:             RecoveryCreated,
		LastUserSequence: s.Current.LastUserSequence,
		CheckpointID:     s.Catalog.Index.ID,
		CoveredSequence:  s.Catalog.Index.CoveredSequence,
	}
}

func newTargetDirectoryPath(destination string) (string, error) {
	absolute, err := filepath.Abs(destination)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(absolute))
	if err != nil {
		return "", err
	}
	target := filepath.Join(parent, filepath.Base(absolute))
	if _, err := os.Lstat(target); err == nil {
		return "", &os.PathError{Op: "publish", Path: target, Err: os.ErrExist}
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return target, nil
}

// CreateSorted streams strictly increasing key-value entries into sequential
// SnapshotKind DATA segments and a bottom-up B+tree INDEX checkpoint inside a
// private staging directory, then publishes the new database atomically.
func CreateSorted(
	ctx context.Context, destination string, cfg Config, btreeBudget int64, fs *IO,
	produce func(emit func(key, value []byte) error) error,
) (_ *CreatedSortedImage, returned error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	target, err := newTargetDirectoryPath(destination)
	if err != nil {
		return nil, err
	}
	stage, err := os.MkdirTemp(filepath.Dir(target), ".tarp-create-")
	if err != nil {
		return nil, err
	}
	published := false
	defer func() {
		if !published {
			returned = errors.Join(returned, cleanStage(fs, stage, "create"))
		}
	}()

	var uuid [16]byte
	if _, err := rand.Read(uuid[:]); err != nil {
		return nil, err
	}
	var nextID uint64
	allocateID := func() (uint64, error) {
		if nextID == math.MaxUint64 {
			return 0, errors.New("storage: file identity exhausted")
		}
		nextID++
		return nextID, nil
	}

	workDir := filepath.Join(stage, ".tarp-work")
	if err := os.Mkdir(workDir, 0700); err != nil {
		return nil, err
	}
	tree, err := btree.NewIn(workDir, btreeBudget)
	if err != nil {
		return nil, &IndexWorkError{Err: err}
	}
	defer func() {
		if tree != nil {
			returned = errors.Join(returned, tree.Close())
		}
	}()

	var (
		entries                []format.CatalogEntry
		counts                 []indexCheckpointCounts
		ranges                 = make(map[uint64]*snapshotRange)
		fences                 fenceCache
		fd                     *os.File
		buffered               *bufio.Writer
		digest                 hash.Hash
		segID                  uint64
		offset                 int64
		liveKeys, liveBytes    int64
		bounds                 snapshotBoundsBuilder
		seq                    uint64
		largestLiveRecordBytes int64
		largestLiveValueBytes  int64
	)
	defer func() {
		if fd != nil {
			returned = errors.Join(returned, fd.Close())
		}
	}()

	finishSegment := func() error {
		if fd == nil {
			return nil
		}
		if err := buffered.Flush(); err != nil {
			return fault("create.data.write", publication.NotApplied, false, err)
		}
		syncErr := errors.Join(fs.Sync(fd, "create.data.sync"), fd.Close())
		fd = nil
		if syncErr != nil {
			return fault("create.data.sync", publication.NotApplied, false, syncErr)
		}
		entries = append(entries, format.CatalogEntry{
			ID:             segID,
			Bytes:          offset,
			Kind:           format.SnapshotKind,
			DataFileDigest: [sha256.Size]byte(digest.Sum(nil)),
		})
		counts = append(counts, indexCheckpointCounts{
			liveKeys:  liveKeys,
			liveBytes: liveBytes,
		})
		ranges[segID] = &snapshotRange{
			recordCount: bounds.recordCount,
			lastOffset:  bounds.lastOffset,
			firstBytes:  len(bounds.first),
			lastBytes:   len(bounds.last),
			digest:      boundsDigest(bounds.first, bounds.last),
		}
		fences.put(segID, bounds.first, bounds.last)
		bounds = snapshotBoundsBuilder{}
		liveKeys, liveBytes = 0, 0
		return nil
	}

	buildErr := tree.(index.SortedBuilder).BuildSorted(ctx, func(put func(string, index.Address) error) error {
		if produce == nil {
			return nil
		}
		return produce(func(key, value []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(key) == 0 {
				return errors.New("storage: empty sorted key")
			}
			if seq == math.MaxUint64 {
				return fault("create.sequence", publication.NotApplied, false, errors.New("storage: sequence exhausted"))
			}
			keyBytes, valueBytes := uint64(len(key)), uint64(len(value))
			if cfg.TargetSegmentBytes <= format.SegmentHeaderBytes ||
				!entrysize.Representable(keyBytes, valueBytes) ||
				entrysize.RecordBytes(keyBytes, valueBytes) > uint64(cfg.TargetSegmentBytes-format.SegmentHeaderBytes) {
				return errors.New("storage: sorted record cannot fit one DATA segment")
			}
			recordSize := int64(entrysize.RecordBytes(keyBytes, valueBytes))
			if fd == nil || offset > cfg.TargetSegmentBytes-recordSize {
				if err := finishSegment(); err != nil {
					return err
				}
				var idErr error
				segID, idErr = allocateID()
				if idErr != nil {
					return fault("create.data.identity", publication.NotApplied, false, idErr)
				}
				var openErr error
				fd, openErr = os.OpenFile(filepath.Join(stage, DataName(uuid, segID)), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
				if openErr != nil {
					return fault("create.data.create", publication.NotApplied, false, openErr)
				}
				if digest == nil {
					digest = sha256.New()
				} else {
					digest.Reset()
				}
				w := &outputWriter{fs: fs, fd: fd, hash: digest, point: "create.data.write"}
				if buffered == nil {
					buffered = bufio.NewWriterSize(w, 32<<10)
				} else {
					buffered.Reset(w)
				}
				segHeader := format.EncodeSegmentHeader(format.SegmentHeader{UUID: uuid, ID: segID, Kind: format.SnapshotKind})
				if _, err := buffered.Write(segHeader); err != nil {
					return fault("create.data.write", publication.NotApplied, false, err)
				}
				offset = format.SegmentHeaderBytes
			}
			seq++
			recOffset := offset
			var recHeader [format.RecordHeaderBytes]byte
			format.EncodeRecordHeader(&recHeader, format.Put, seq, key, value)
			for _, chunk := range [3][]byte{recHeader[:], key, value} {
				if _, err := buffered.Write(chunk); err != nil {
					return fault("create.data.write", publication.NotApplied, false, err)
				}
			}
			offset += recordSize
			liveKeys++
			liveBytes += recordSize
			largestLiveRecordBytes = max(largestLiveRecordBytes, recordSize)
			largestLiveValueBytes = max(largestLiveValueBytes, int64(valueBytes))
			keyStr := string(key)
			bounds.add(keyStr, recOffset)
			if err := put(keyStr, index.Address{
				FileID:       segID,
				RecordOffset: recOffset,
				RecordBytes:  recordSize,
				ValueBytes:   int64(valueBytes),
				Sequence:     seq,
			}); err != nil {
				return &IndexWorkError{Err: err}
			}
			return nil
		})
	})
	if buildErr != nil {
		return nil, buildErr
	}
	if err := finishSegment(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	activeID, err := allocateID()
	if err != nil {
		return nil, fault("create.active.identity", publication.NotApplied, false, err)
	}
	if err := writeEmptyActiveSegment(stage, uuid, activeID, fs); err != nil {
		return nil, err
	}

	indexID, err := allocateID()
	if err != nil {
		return nil, fault("create.index.identity", publication.NotApplied, false, err)
	}
	layout := format.Catalog{
		UUID:                     uuid,
		CheckpointCutoffSequence: seq,
		PrunedThroughSequence:    seq,
		ActiveID:                 activeID,
		Entries:                  entries,
	}
	descriptor, err := writeCreatedIndexCheckpoint(
		ctx, stage, indexID, layout, counts, seq,
		largestLiveRecordBytes, largestLiveValueBytes, tree, fs,
	)
	if err != nil {
		return nil, err
	}
	closeErr := tree.Close()
	tree = nil
	if closeErr != nil {
		return nil, &IndexWorkError{Err: closeErr}
	}
	if err := os.RemoveAll(workDir); err != nil {
		return nil, fault("create.work.cleanup", publication.NotApplied, false, err)
	}

	manifestID, err := allocateID()
	if err != nil {
		return nil, fault("create.catalog.identity", publication.NotApplied, false, err)
	}
	catalog := layout
	catalog.Index = descriptor
	manifestBytes := format.EncodeCatalog(catalog)
	if err := fs.NewFile(filepath.Join(stage, ManifestName(uuid, manifestID)), manifestBytes, "create.catalog"); err != nil {
		return nil, fault("create.catalog", publication.NotApplied, false, err)
	}
	frontier := format.Frontier{
		UUID:                     uuid,
		ManifestID:               manifestID,
		ManifestDigest:           sha256.Sum256(manifestBytes),
		PublicationGeneration:    1,
		ActiveID:                 activeID,
		ActiveCommittedEndOffset: format.SegmentHeaderBytes,
		LastUserSequence:         seq,
	}
	if err := fs.NewFile(filepath.Join(stage, "CURRENT"), format.EncodeFrontier(frontier), "create.current"); err != nil {
		return nil, fault("create.current", publication.NotApplied, false, err)
	}
	if err := fs.NewFile(filepath.Join(stage, "LOCK"), nil, "create.lock"); err != nil {
		return nil, fault("create.lock", publication.NotApplied, false, err)
	}
	if err := publishDirectory(ctx, fs, stage, target, "create"); err != nil {
		return nil, err
	}
	published = true
	return &CreatedSortedImage{Dir: target, ranges: ranges, fences: fences}, nil
}

func writeEmptyActiveSegment(stage string, uuid [16]byte, activeID uint64, fs *IO) (returned error) {
	fd, err := os.OpenFile(filepath.Join(stage, DataName(uuid, activeID)), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return fault("create.active.create", publication.NotApplied, false, err)
	}
	defer func() {
		if fd != nil {
			returned = errors.Join(returned, fd.Close())
		}
	}()
	header := format.EncodeSegmentHeader(format.SegmentHeader{UUID: uuid, ID: activeID, Kind: format.RawLogKind})
	if err := fs.Write(fd, header, 0, "create.active.write"); err != nil {
		return fault("create.active.write", publication.NotApplied, false, err)
	}
	syncErr := errors.Join(fs.Sync(fd, "create.active.sync"), fd.Close())
	fd = nil
	if syncErr != nil {
		return fault("create.active.sync", publication.NotApplied, false, syncErr)
	}
	return nil
}

func writeCreatedIndexCheckpoint(
	ctx context.Context, stage string, indexID uint64, layout format.Catalog,
	counts []indexCheckpointCounts, liveKeys uint64,
	largestLiveRecordBytes, largestLiveValueBytes int64,
	tree index.Backend, fs *IO,
) (_ format.IndexCheckpoint, returned error) {
	coveredEntries := uint64(len(layout.Entries))
	fingerprint, err := layout.CoveredLayoutFingerprint(coveredEntries, liveKeys)
	if err != nil {
		return format.IndexCheckpoint{}, err
	}
	fd, err := os.OpenFile(filepath.Join(stage, IndexName(layout.UUID, indexID)), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return format.IndexCheckpoint{}, fault("create.index.create", publication.NotApplied, false, err)
	}
	defer func() {
		if fd != nil {
			returned = errors.Join(returned, fd.Close())
		}
	}()
	metadata := sha256.New()
	writer := &outputWriter{fs: fs, fd: fd, offset: indexHeaderBytes, hash: metadata, point: "create.index.write"}
	out := bufio.NewWriterSize(writer, 32<<10)
	encodedLayout := format.EncodeCatalog(layout)
	if _, err := out.Write(encodedLayout); err != nil {
		return format.IndexCheckpoint{}, fault("create.index.write", publication.NotApplied, false, err)
	}
	put := binary.LittleEndian.PutUint64
	var raw [indexCountsBytes]byte
	for _, c := range counts {
		if err := ctx.Err(); err != nil {
			return format.IndexCheckpoint{}, err
		}
		put(raw[:8], uint64(c.deletes))
		put(raw[8:16], uint64(c.liveKeys))
		put(raw[16:24], uint64(c.liveBytes))
		if _, err := out.Write(raw[:]); err != nil {
			return format.IndexCheckpoint{}, fault("create.index.write", publication.NotApplied, false, err)
		}
	}
	if err := out.Flush(); err != nil {
		return format.IndexCheckpoint{}, fault("create.index.write", publication.NotApplied, false, err)
	}
	packedStart := writer.offset
	writer.hash = nil
	pages := indexPageWriter{packed: out, fs: fs, fd: fd, start: packedStart}
	if err := btree.ExportPacked(ctx, tree, &pages); err != nil {
		return format.IndexCheckpoint{}, &IndexWorkError{Err: err}
	}
	if err := pages.finish(); err != nil {
		return format.IndexCheckpoint{}, fault("create.index.write", publication.NotApplied, false, err)
	}
	if err := out.Flush(); err != nil {
		return format.IndexCheckpoint{}, fault("create.index.write", publication.NotApplied, false, err)
	}
	var header [indexHeaderBytes]byte
	copy(header[:8], indexSignature)
	copy(header[8:40], fingerprint[:])
	put(header[40:48], coveredEntries)
	put(header[48:56], uint64(len(encodedLayout)))
	put(header[56:64], uint64(pages.size))
	put(header[64:72], liveKeys)
	put(header[72:80], uint64(largestLiveRecordBytes))
	put(header[80:88], uint64(largestLiveValueBytes))
	copy(header[88:120], pages.root[:])
	if err := fs.Write(fd, header[:], 0, "create.index.header"); err != nil {
		return format.IndexCheckpoint{}, fault("create.index.header", publication.NotApplied, false, err)
	}
	_, _ = metadata.Write(header[:])
	_, _ = metadata.Write(pages.header)
	syncErr := errors.Join(fs.Sync(fd, "create.index.sync"), fd.Close())
	fd = nil
	if syncErr != nil {
		return format.IndexCheckpoint{}, fault("create.index.sync", publication.NotApplied, false, syncErr)
	}
	return format.IndexCheckpoint{
		ID:                       indexID,
		Bytes:                    pages.end,
		CoveredSequence:          liveKeys,
		CoveredCatalogEntries:    coveredEntries,
		CoveredLayoutFingerprint: fingerprint,
		IndexFileDigest:          [32]byte(metadata.Sum(nil)),
	}, nil
}

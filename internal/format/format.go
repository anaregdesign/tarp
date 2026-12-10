// Package format contains the storage and backup wire codecs.
package format

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sync"

	"github.com/anaregdesign/tarp/internal/entrysize"
)

const (
	SegmentHeaderBytes      = 64
	RecordHeaderBytes       = entrysize.RecordHeaderBytes
	FrontierBytes           = 128
	ReservedFrontierBytes   = 144
	ReservedBatchMaxRecords = 2
	ReservedBatchMinBytes   = ReservedBatchMaxRecords * (RecordHeaderBytes + 1)
	MaxMixedReserveRecords  = math.MaxUint16
	ReservedDataBlockBytes  = 4096
	RawLogKind              = 1
	SnapshotKind            = 2
	CleanedLogKind          = 3
	Put                     = 1
	Delete                  = 2
)

var (
	ErrCorrupt     = errors.New("format: corrupt data")
	ErrUnsupported = errors.New("format: unsupported storage signature")
	table          = crc32.MakeTable(crc32.Castagnoli)
	order          = binary.LittleEndian
)

func bad(message string) error { return fmt.Errorf("%w: %s", ErrCorrupt, message) }

func zero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// SegmentHeader identifies a DATA segment and its format kind.
type SegmentHeader struct {
	UUID [16]byte
	ID   uint64
	Kind uint32
}

func EncodeSegmentHeader(s SegmentHeader) []byte {
	b := make([]byte, SegmentHeaderBytes)
	copy(b, "TARPSEGM")
	order.PutUint16(b[10:], SegmentHeaderBytes)
	order.PutUint32(b[12:], s.Kind)
	copy(b[16:], s.UUID[:])
	order.PutUint64(b[32:], s.ID)
	order.PutUint32(b[60:], crc32.Checksum(b[:60], table))
	return b
}

func DecodeSegmentHeader(b []byte) (SegmentHeader, error) {
	var s SegmentHeader
	if len(b) != SegmentHeaderBytes {
		return s, bad("segment header length")
	}
	if string(b[:8]) != "TARPSEGM" || !zero(b[8:10]) {
		return s, bad("segment header signature or reserved bytes")
	}
	if order.Uint16(b[10:]) != SegmentHeaderBytes || !zero(b[40:60]) ||
		crc32.Checksum(b[:60], table) != order.Uint32(b[60:]) {
		return s, bad("segment header")
	}
	s.Kind = order.Uint32(b[12:])
	if s.Kind != RawLogKind && s.Kind != SnapshotKind && s.Kind != CleanedLogKind {
		return s, bad("segment kind")
	}
	copy(s.UUID[:], b[16:32])
	s.ID = order.Uint64(b[32:])
	if s.ID == 0 {
		return s, bad("zero segment identity")
	}
	return s, nil
}

// RecordHeader describes one DATA record. Its encoded key and value follow the header.
type RecordHeader struct {
	Kind                 uint8
	Sequence             uint64
	KeyBytes, ValueBytes int64
	PayloadCRC           uint32
}

func (r RecordHeader) EncodedRecordBytes() int64 {
	return entrysize.RecordBytes(r.KeyBytes, r.ValueBytes)
}

// EncodeRecordHeader computes the wire header over caller-owned key and value bytes.
func EncodeRecordHeader(b *[RecordHeaderBytes]byte, kind uint8, sequence uint64, key, value []byte) {
	*b = [RecordHeaderBytes]byte{}
	copy(b[:], "TARPRECD")
	b[10] = kind
	order.PutUint64(b[16:], sequence)
	order.PutUint64(b[24:], uint64(len(key)))
	order.PutUint64(b[32:], uint64(len(value)))
	sum := crc32.Update(crc32.Checksum(key, table), table, value)
	order.PutUint32(b[40:], sum)
	order.PutUint32(b[12:], crc32.Checksum(b[:], table))
}

func EncodeRecord(kind uint8, sequence uint64, key, value []byte) []byte {
	b := make([]byte, entrysize.RecordBytes(len(key), len(value)))
	keyEnd := RecordHeaderBytes + len(key)
	copy(b[RecordHeaderBytes:keyEnd], key)
	copy(b[keyEnd:], value)
	EncodeRecordHeader((*[RecordHeaderBytes]byte)(b), kind, sequence, b[RecordHeaderBytes:keyEnd], b[keyEnd:])
	return b
}

func DecodeRecordHeader(b []byte, available int64) (RecordHeader, error) {
	var scratch [RecordHeaderBytes]byte
	return decodeRecordHeader(b, available, &scratch)
}

// ValidPayload verifies the lengths and checksum of a decoded record.
func (r RecordHeader) ValidPayload(key, value []byte) bool {
	return int64(len(key)) == r.KeyBytes && int64(len(value)) == r.ValueBytes &&
		crc32.Update(crc32.Checksum(key, table), table, value) == r.PayloadCRC
}

// A sequential decoder can reuse its checksum scratch across a whole file.
func decodeRecordHeader(b []byte, available int64, scratch *[RecordHeaderBytes]byte) (RecordHeader, error) {
	var r RecordHeader
	if len(b) != RecordHeaderBytes || available < RecordHeaderBytes {
		return r, bad("incomplete committed record header")
	}
	if string(b[:8]) != "TARPRECD" || !zero(b[8:10]) {
		return r, bad("record signature or reserved bytes")
	}
	copy(scratch[:], b)
	clear(scratch[12:16])
	if crc32.Checksum(scratch[:], table) != order.Uint32(b[12:]) {
		return r, bad("record header checksum")
	}
	if b[11] != 0 {
		return r, bad("record flags")
	}
	if !zero(b[44:48]) {
		return r, bad("record reserved bytes")
	}
	r.Kind, r.Sequence = b[10], order.Uint64(b[16:])
	k, v := order.Uint64(b[24:]), order.Uint64(b[32:])
	if k == 0 || k > math.MaxInt64-RecordHeaderBytes ||
		v > math.MaxInt64-RecordHeaderBytes-k || k+v > uint64(available-RecordHeaderBytes) {
		return r, bad("record lengths")
	}
	r.KeyBytes, r.ValueBytes, r.PayloadCRC = int64(k), int64(v), order.Uint32(b[40:])
	if r.Sequence == 0 || r.Kind != Put && r.Kind != Delete || r.Kind == Delete && v != 0 {
		return r, bad("record kind, sequence or tombstone")
	}
	return r, nil
}

// Scan verifies complete records without allocating their values.
func Scan(ctx context.Context, f io.ReaderAt, end int64, visit func(int64, RecordHeader, string) error) error {
	if end < SegmentHeaderBytes {
		return bad("segment end")
	}
	const start = int64(SegmentHeaderBytes)
	if end == start {
		return ctx.Err()
	}
	size := int(min(int64(streamChunkBytes), end-start))
	stream := bufio.NewReaderSize(io.NewSectionReader(exactReadAt{f}, start, end-start), size)
	buffer := make([]byte, size)
	for offset := start; offset < end; {
		record, key, err := ReadRecordKey(ctx, stream, offset, end-offset, buffer)
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%w: truncated record at offset %d: %w", ErrCorrupt, offset, err)
		}
		if err != nil {
			return fmt.Errorf("record at offset %d: %w", offset, err)
		}
		if err := visit(offset, record, key); err != nil {
			return fmt.Errorf("record at offset %d: %w", offset, err)
		}
		offset += record.EncodedRecordBytes()
	}
	return ctx.Err()
}

// A buffered reader can defer an I/O error beyond the selected end. Pass
// a read-ahead chunk to the decoder only when the underlying read completed successfully.
type exactReadAt struct{ io.ReaderAt }

func (r exactReadAt) ReadAt(b []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(b, off)
	if n == len(b) && (err == nil || err == io.EOF) {
		return n, nil
	}
	if err == nil {
		err = io.ErrUnexpectedEOF
	}
	return 0, err
}

// Read small indexed records in one I/O. Only a value-sized copy enters the
// cache. Larger reads validate the header before allocating the payload.
const indexedReadBufferBytes = 8 << 10

var indexedReadBuffers = sync.Pool{
	New: func() any { return new([indexedReadBufferBytes]byte) },
}

func ReadValue(f io.ReaderAt, offset, size int64, key string, sequence uint64) ([]byte, error) {
	if size <= RecordHeaderBytes || size > math.MaxInt || offset < 0 || offset > math.MaxInt64-size {
		return nil, bad("indexed record bounds")
	}
	var first []byte
	if size <= indexedReadBufferBytes {
		buf := indexedReadBuffers.Get().(*[indexedReadBufferBytes]byte)
		defer indexedReadBuffers.Put(buf)
		first = buf[:size]
	} else {
		first = make([]byte, RecordHeaderBytes)
	}
	if err := readChunk(context.Background(), f, first, offset); err != nil {
		return nil, err
	}
	if int64(len(first)) == size {
		return DecodeIndexedValue(first, []byte(key), sequence)
	}
	r, err := decodeIndexedHeader(first[:RecordHeaderBytes], size, len(key), sequence)
	if err != nil {
		return nil, err
	}
	k := make([]byte, len(key))
	if err := readChunk(context.Background(), f, k, offset+RecordHeaderBytes); err != nil {
		return nil, err
	}
	value := make([]byte, int(r.ValueBytes))
	if len(value) != 0 {
		if err := readChunk(context.Background(), f, value, offset+RecordHeaderBytes+r.KeyBytes); err != nil {
			return nil, err
		}
	}
	if !bytes.Equal(k, []byte(key)) || crc32.Update(crc32.Checksum(k, table), table, value) != r.PayloadCRC {
		return nil, bad("indexed record payload")
	}
	return value, nil
}

// Frontier is the committed selection in CURRENT. ActiveCommittedEndOffset is
// exclusive. LastUserSequence is the inclusive user sequence at that boundary.
type Frontier struct {
	UUID                              [16]byte
	PublicationGeneration, ManifestID uint64
	ManifestDigest                    [32]byte
	ActiveID                          uint64
	ActiveCommittedEndOffset          int64
	LastUserSequence                  uint64
	Recovery                          RecoveryLimits
	Reserve                           PublicationReserve
}

// RecoveryLimits binds the recovery envelope to CURRENT. Both limits are zero
// in an unenrolled database.
type RecoveryLimits struct {
	MaxUserSequence, MaxKeyBytes uint64
}

func (r RecoveryLimits) Enabled() bool { return r != (RecoveryLimits{}) }

// PublicationReserve binds the fixed active DATA extent and remaining
// publications to the selected cut. Zero remaining still means enrolled.
type PublicationReserve struct {
	DataEnd               int64
	BatchBytes, Remaining uint32
	BatchRecords          uint32 // Zero in the overwrite-only variant.
}

func (r PublicationReserve) Enabled() bool { return r != (PublicationReserve{}) }

func (r PublicationReserve) RecordLimit() uint32 {
	if r.BatchRecords == 0 {
		return ReservedBatchMaxRecords
	}
	return r.BatchRecords
}

func (r PublicationReserve) ValidBatchLimits() bool {
	if r.BatchRecords == 0 {
		return r.BatchBytes >= ReservedBatchMinBytes
	}
	return r.BatchRecords <= MaxMixedReserveRecords && r.BatchBytes >= RecordHeaderBytes+1
}

func (f Frontier) EncodedBytes() int {
	if f.Reserve.Enabled() {
		return ReservedFrontierBytes
	}
	return FrontierBytes
}

func EncodeFrontier(f Frontier) []byte {
	b := make([]byte, f.EncodedBytes())
	copy(b, "TARPHEAD")
	order.PutUint16(b[10:], uint16(len(b)))
	copy(b[16:], f.UUID[:])
	order.PutUint64(b[32:], f.PublicationGeneration)
	order.PutUint64(b[40:], f.ManifestID)
	copy(b[48:], f.ManifestDigest[:])
	order.PutUint64(b[80:], f.ActiveID)
	order.PutUint64(b[88:], uint64(f.ActiveCommittedEndOffset))
	order.PutUint64(b[96:], f.LastUserSequence)
	order.PutUint64(b[104:], f.Recovery.MaxUserSequence)
	order.PutUint64(b[112:], f.Recovery.MaxKeyBytes)
	if f.Reserve.Enabled() {
		version := uint16(1)
		if f.Reserve.BatchRecords != 0 {
			version = 2
		}
		order.PutUint16(b[8:], version)
		order.PutUint64(b[120:], uint64(f.Reserve.DataEnd))
		order.PutUint32(b[128:], f.Reserve.BatchBytes)
		order.PutUint32(b[132:], f.Reserve.Remaining)
		order.PutUint32(b[136:], f.Reserve.BatchRecords)
	}
	end := len(b) - 4
	order.PutUint32(b[end:], crc32.Checksum(b[:end], table))
	return b
}

// CheckFrontierSignature identifies the canonical outer envelope without
// inspecting data files or acquiring a potentially creating directory lock.
func CheckFrontierSignature(prefix []byte) error {
	if len(prefix) < 8 {
		return bad("incomplete frontier signature")
	}
	if string(prefix[:8]) != "TARPHEAD" {
		return ErrUnsupported
	}
	return nil
}

func DecodeFrontier(b []byte) (Frontier, error) {
	var f Frontier
	if err := CheckFrontierSignature(b); err != nil {
		return f, err
	}
	if len(b) != FrontierBytes && len(b) != ReservedFrontierBytes {
		return f, bad("frontier length")
	}
	version, reserved := order.Uint16(b[8:]), 120
	if len(b) == ReservedFrontierBytes {
		if version != 1 && version != 2 {
			return f, bad("frontier version")
		}
		reserved = 136
		if version == 2 {
			reserved = 140
		}
	} else if version != 0 {
		return f, bad("frontier version")
	}
	checksum := len(b) - 4
	if int(order.Uint16(b[10:])) != len(b) || !zero(b[12:16]) ||
		!zero(b[reserved:checksum]) || crc32.Checksum(b[:checksum], table) != order.Uint32(b[checksum:]) {
		return f, bad("frontier checksum or fields")
	}
	copy(f.UUID[:], b[16:32])
	f.PublicationGeneration, f.ManifestID = order.Uint64(b[32:]), order.Uint64(b[40:])
	copy(f.ManifestDigest[:], b[48:80])
	f.ActiveID = order.Uint64(b[80:])
	end := order.Uint64(b[88:])
	if end < SegmentHeaderBytes || end > math.MaxInt64 || f.PublicationGeneration == 0 || f.ManifestID == 0 || f.ActiveID == 0 || f.ActiveID == f.ManifestID {
		return f, bad("frontier bounds")
	}
	f.ActiveCommittedEndOffset, f.LastUserSequence = int64(end), order.Uint64(b[96:])
	f.Recovery = RecoveryLimits{MaxUserSequence: order.Uint64(b[104:]), MaxKeyBytes: order.Uint64(b[112:])}
	if r := f.Recovery; r.Enabled() && (r.MaxUserSequence == 0 || r.MaxUserSequence < f.LastUserSequence ||
		r.MaxKeyBytes == 0 || r.MaxKeyBytes > math.MaxInt64-RecordHeaderBytes) {
		return Frontier{}, bad("frontier recovery limits")
	}
	if version != 0 {
		r := PublicationReserve{
			DataEnd: int64(order.Uint64(b[120:])), BatchBytes: order.Uint32(b[128:]), Remaining: order.Uint32(b[132:]),
			BatchRecords: order.Uint32(b[136:]),
		}
		if !f.Recovery.Enabled() || r.DataEnd < f.ActiveCommittedEndOffset ||
			r.DataEnd%ReservedDataBlockBytes != 0 || !r.ValidBatchLimits() || version == 2 && r.BatchRecords == 0 {
			return Frontier{}, bad("frontier publication reserve")
		}
		f.Reserve = r
	}
	return f, nil
}

// CatalogEntry describes a snapshot segment or a log sequence interval. A
// cleaned interval can have no physical DATA segment. ActiveEntry derives the
// descriptor for the active log from the catalog and committed frontier.
type CatalogEntry struct {
	ID                          uint64
	Bytes                       int64
	Kind                        uint32
	PhysicalBlocks              uint32 // Exact length in 4 KiB blocks, or zero when physical and selected lengths agree.
	FirstSequence, LastSequence uint64
	DataFileDigest              [sha256.Size]byte
}

func (f CatalogEntry) PhysicalBytes() int64 {
	if f.PhysicalBlocks != 0 {
		return int64(f.PhysicalBlocks) * ReservedDataBlockBytes
	}
	return f.Bytes
}

// HasPhysicalFile reports whether this catalog entry names a DATA file.
// A cleaned interval with no retained records still contributes sequence coverage.
func (f CatalogEntry) HasPhysicalFile() bool { return f.ID != 0 }

// IndexCheckpoint identifies an immutable packed index and the catalog prefix it covers.
type IndexCheckpoint struct {
	ID                                     uint64
	Bytes                                  int64
	IndexFileDigest                        [sha256.Size]byte
	CoveredSequence, CoveredCatalogEntries uint64
	CoveredLayoutFingerprint               [sha256.Size]byte
}

const IndexCheckpointBytes = 96

func EncodeIndexCheckpoint(d IndexCheckpoint) [IndexCheckpointBytes]byte {
	var b [IndexCheckpointBytes]byte
	order.PutUint64(b[:8], d.ID)
	order.PutUint64(b[8:16], uint64(d.Bytes))
	copy(b[16:48], d.IndexFileDigest[:])
	order.PutUint64(b[48:56], d.CoveredSequence)
	order.PutUint64(b[56:64], d.CoveredCatalogEntries)
	copy(b[64:96], d.CoveredLayoutFingerprint[:])
	return b
}

func DecodeIndexCheckpoint(b []byte) (IndexCheckpoint, error) {
	if len(b) != IndexCheckpointBytes {
		return IndexCheckpoint{}, bad("index descriptor length")
	}
	d := IndexCheckpoint{
		ID: order.Uint64(b[:8]), Bytes: int64(order.Uint64(b[8:16])),
		IndexFileDigest: [32]byte(b[16:48]), CoveredSequence: order.Uint64(b[48:56]),
		CoveredCatalogEntries: order.Uint64(b[56:64]), CoveredLayoutFingerprint: [32]byte(b[64:96]),
	}
	if d.Bytes < 0 || d.ID == 0 && d != (IndexCheckpoint{}) {
		return IndexCheckpoint{}, bad("index descriptor fields")
	}
	return d, nil
}

// Catalog is the layout selected by CURRENT. Entries lists snapshot segments
// and sealed log intervals. ActiveID identifies the separate active log.
type Catalog struct {
	UUID                                            [16]byte
	CheckpointCutoffSequence, PrunedThroughSequence uint64
	ActiveID                                        uint64
	Entries                                         []CatalogEntry
	Index                                           IndexCheckpoint
}

const metadataEnvelopeBytes = 32

func envelope(magic string, payload []byte) []byte {
	b := make([]byte, metadataEnvelopeBytes+len(payload))
	copy(b, magic)
	order.PutUint64(b[12:], uint64(len(payload)))
	order.PutUint32(b[20:], crc32.Checksum(payload, table))
	order.PutUint32(b[24:], crc32.Checksum(b[:32], table))
	copy(b[32:], payload)
	return b
}

func payload(b []byte, magic string) ([]byte, error) {
	if len(b) < 8 {
		return nil, bad("incomplete metadata signature")
	}
	if string(b[:8]) != magic {
		if magic == backupSignature {
			return nil, ErrUnsupported
		}
		return nil, bad("selected metadata signature")
	}
	if len(b) < 32 {
		return nil, bad("metadata header")
	}
	h := [32]byte{}
	copy(h[:], b[:32])
	clear(h[24:28])
	if !zero(b[8:12]) || !zero(b[28:32]) || order.Uint64(b[12:]) != uint64(len(b)-32) ||
		crc32.Checksum(h[:], table) != order.Uint32(b[24:]) ||
		crc32.Checksum(b[32:], table) != order.Uint32(b[20:]) {
		return nil, bad("metadata bounds or checksum")
	}
	return b[32:], nil
}

const (
	catalogHeaderBytes = 144
	catalogEntryBytes  = 72
)

func CatalogEncodedBytes(entries int) uint64 {
	return 32 + catalogHeaderBytes + uint64(entries)*catalogEntryBytes
}

func EncodeCatalog(c Catalog) []byte {
	return envelope("TARPMNFT", encodeCatalogPayload(c))
}

func encodeCatalogPayload(c Catalog) []byte {
	p := make([]byte, catalogHeaderBytes+catalogEntryBytes*len(c.Entries))
	copy(p, c.UUID[:])
	order.PutUint64(p[16:], c.CheckpointCutoffSequence)
	order.PutUint64(p[24:], c.PrunedThroughSequence)
	order.PutUint64(p[32:], c.ActiveID)
	order.PutUint64(p[40:], uint64(len(c.Entries)))
	d := EncodeIndexCheckpoint(c.Index)
	copy(p[48:144], d[:])
	for i, f := range c.Entries {
		putCatalogEntry(p[catalogHeaderBytes+catalogEntryBytes*i:], f)
	}
	return p
}

func putCatalogEntry(b []byte, f CatalogEntry) {
	order.PutUint64(b, f.ID)
	order.PutUint64(b[8:], uint64(f.Bytes))
	order.PutUint32(b[16:], f.Kind)
	order.PutUint32(b[20:], f.PhysicalBlocks)
	order.PutUint64(b[24:], f.FirstSequence)
	order.PutUint64(b[32:], f.LastSequence)
	copy(b[40:72], f.DataFileDigest[:])
}

// CoveredLayoutFingerprint hashes the covered catalog prefix, including empty
// log intervals. The prefix must include every snapshot segment.
func (c Catalog) CoveredLayoutFingerprint(coveredEntries, coveredSequence uint64) ([sha256.Size]byte, error) {
	if coveredEntries > uint64(len(c.Entries)) || coveredEntries < uint64(len(c.Entries)) && c.Entries[coveredEntries].Kind == SnapshotKind {
		return [sha256.Size]byte{}, bad("index checkpoint catalog prefix")
	}
	prefix := c
	prefix.Entries = c.Entries[:coveredEntries]
	if coveredSequence != prefix.SealedThroughSequence() || c.PrunedThroughSequence > coveredSequence {
		return [sha256.Size]byte{}, bad("checkpoint sequence")
	}
	h := sha256.New()
	h.Write([]byte("TARPLAYT"))
	h.Write(c.UUID[:])
	var b [catalogEntryBytes]byte
	order.PutUint64(b[:], c.CheckpointCutoffSequence)
	order.PutUint64(b[8:], c.PrunedThroughSequence)
	order.PutUint64(b[16:], coveredSequence)
	order.PutUint64(b[24:], coveredEntries)
	h.Write(b[:32])
	for _, f := range prefix.Entries {
		putCatalogEntry(b[:], f)
		h.Write(b[:])
	}
	return [sha256.Size]byte(h.Sum(nil)), nil
}

func DecodeCatalog(b []byte) (Catalog, error) {
	p, err := payload(b, "TARPMNFT")
	if err != nil {
		return Catalog{}, err
	}
	c, err := decodeCatalogPayload(p)
	if err == nil {
		err = ValidateCatalog(c)
	}
	return c, err
}

func decodeCatalogPayload(p []byte) (Catalog, error) {
	var c Catalog
	if len(p) < catalogHeaderBytes {
		return c, bad("catalog length")
	}
	entries := p[catalogHeaderBytes:]
	if len(entries)%catalogEntryBytes != 0 || order.Uint64(p[40:]) != uint64(len(entries)/catalogEntryBytes) {
		return c, bad("catalog count")
	}
	copy(c.UUID[:], p[:16])
	c.CheckpointCutoffSequence, c.PrunedThroughSequence, c.ActiveID = order.Uint64(p[16:]), order.Uint64(p[24:]), order.Uint64(p[32:])
	if c.ActiveID == 0 || c.CheckpointCutoffSequence > c.PrunedThroughSequence {
		return c, bad("catalog identity or pruning boundary")
	}
	var err error
	c.Index, err = DecodeIndexCheckpoint(p[48:144])
	if err != nil || c.Index.ID == c.ActiveID {
		return c, bad("catalog index descriptor")
	}
	c.Entries = make([]CatalogEntry, 0, len(entries)/catalogEntryBytes)
	for q := entries; len(q) != 0; q = q[catalogEntryBytes:] {
		id, n, kind := order.Uint64(q), order.Uint64(q[8:]), order.Uint32(q[16:])
		first, last := order.Uint64(q[24:]), order.Uint64(q[32:])
		if kind != SnapshotKind && kind != RawLogKind && kind != CleanedLogKind || n > math.MaxInt64 {
			return c, bad("catalog entry kind or size")
		}
		c.Entries = append(c.Entries, CatalogEntry{ID: id, Bytes: int64(n), Kind: kind, PhysicalBlocks: order.Uint32(q[20:]),
			FirstSequence: first, LastSequence: last, DataFileDigest: [32]byte(q[40:72])})
	}
	return c, nil
}

// ValidateCatalog checks all selected identities and the full sequence coverage
// of a materialized catalog, including one assembled from incremental edits.
func ValidateCatalog(c Catalog) error {
	seen := map[uint64]bool{c.ActiveID: true, c.Index.ID: true}
	previous := c.CheckpointCutoffSequence
	for _, entry := range c.Entries {
		if entry.PhysicalBlocks != 0 && (entry.Kind != RawLogKind || entry.PhysicalBytes() <= entry.Bytes) {
			return bad("catalog padded log length or kind")
		}
		if entry.ID == 0 {
			if entry.Kind != CleanedLogKind || entry.Bytes != 0 || entry.DataFileDigest != [32]byte{} {
				return bad("empty cleaned interval")
			}
		} else {
			if seen[entry.ID] || entry.DataFileDigest == [32]byte{} || entry.Bytes < SegmentHeaderBytes+RecordHeaderBytes+1 {
				return bad("catalog duplicate ID or file length")
			}
			seen[entry.ID] = true
		}
		first, last := entry.FirstSequence, entry.LastSequence
		switch entry.Kind {
		case SnapshotKind:
			if c.CheckpointCutoffSequence == 0 || previous != c.CheckpointCutoffSequence || first != 0 || last != 0 {
				return bad("snapshot segment outside the full DATA checkpoint")
			}
		case RawLogKind, CleanedLogKind:
			if previous == math.MaxUint64 || first != previous+1 || last < first {
				return bad("catalog log sequence coverage")
			}
			if entry.Kind == CleanedLogKind && last > c.PrunedThroughSequence {
				return bad("cleaned interval beyond pruning boundary")
			}
			if entry.Kind == RawLogKind && last-first+1 > uint64(entry.Bytes-SegmentHeaderBytes)/(RecordHeaderBytes+1) {
				return bad("raw interval cannot fit file")
			}
			previous = last
		default:
			return bad("catalog entry kind")
		}
	}
	return nil
}

type BackupFile struct {
	Name   string
	Bytes  int64
	Digest [sha256.Size]byte
}

// Backup source settings are advisory; restore derives live minima by replay.
type Backup struct {
	UUID                                              [16]byte
	LastUserSequence, CheckpointCutoffSequence        uint64
	SourceValueCacheBudgetBytes, SourceMaxRecordBytes int64
	Files                                             []BackupFile
}

const (
	backupSignature          = "TARPBKUP"
	backupPrefixBytes        = 56
	backupFileFixedBytes     = 2 + 8 + sha256.Size
	BackupManifestFixedBytes = metadataEnvelopeBytes + backupPrefixBytes
)

// BackupManifestFileBytes includes the fixed entry and its encoded basename.
func BackupManifestFileBytes(name string) int { return backupFileFixedBytes + len(name) }

func EncodeBackup(b Backup) []byte {
	p := make([]byte, backupPrefixBytes)
	copy(p, b.UUID[:])
	for i, n := range []uint64{b.LastUserSequence, b.CheckpointCutoffSequence, uint64(b.SourceValueCacheBudgetBytes), uint64(b.SourceMaxRecordBytes), uint64(len(b.Files))} {
		order.PutUint64(p[16+8*i:], n)
	}
	for _, f := range b.Files {
		q := make([]byte, BackupManifestFileBytes(f.Name))
		order.PutUint16(q, uint16(len(f.Name)))
		copy(q[2:], f.Name)
		order.PutUint64(q[2+len(f.Name):], uint64(f.Bytes))
		copy(q[10+len(f.Name):], f.Digest[:])
		p = append(p, q...)
	}
	return envelope(backupSignature, p)
}

func DecodeBackup(b []byte) (Backup, error) {
	var result Backup
	p, err := payload(b, backupSignature)
	if err != nil {
		return result, err
	}
	if len(p) < backupPrefixBytes || order.Uint64(p[48:]) > uint64((len(p)-backupPrefixBytes)/43) {
		return result, bad("backup count")
	}
	copy(result.UUID[:], p[:16])
	result.LastUserSequence, result.CheckpointCutoffSequence = order.Uint64(p[16:]), order.Uint64(p[24:])
	result.SourceValueCacheBudgetBytes = int64(order.Uint64(p[32:]))
	result.SourceMaxRecordBytes = int64(order.Uint64(p[40:]))
	if result.SourceValueCacheBudgetBytes < 0 || result.SourceMaxRecordBytes < 0 {
		return result, bad("backup source settings")
	}
	count := order.Uint64(p[48:])
	p = p[backupPrefixBytes:]
	seen := make(map[string]bool)
	for i := uint64(0); i < count; i++ {
		if len(p) < 2 {
			return result, bad("backup file name")
		}
		n := int(order.Uint16(p))
		if n == 0 || n > 96 || len(p) < n+42 {
			return result, bad("backup entry length")
		}
		f := BackupFile{Name: string(p[2 : 2+n])}
		size := order.Uint64(p[2+n:])
		if size > math.MaxInt64 || seen[f.Name] {
			return result, bad("backup size or duplicate file")
		}
		f.Bytes = int64(size)
		copy(f.Digest[:], p[10+n:42+n])
		seen[f.Name] = true
		result.Files = append(result.Files, f)
		p = p[42+n:]
	}
	if len(p) != 0 || result.CheckpointCutoffSequence > result.LastUserSequence {
		return result, bad("backup trailing bytes or cutoff")
	}
	return result, nil
}

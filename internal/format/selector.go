package format

import (
	"crypto/sha256"
	"hash/crc32"
)

const (
	anchorSignature = "TARPSYNC"
	SelectorBytes   = FrontierBytes + sha256.Size + 4
)

// EncodeAnchor creates a live marker requiring a separate end selector.
// Ordinary readers must reject the signature before interpreting its bounds.
func EncodeAnchor(a Frontier) []byte {
	b := EncodeFrontier(a)
	copy(b, anchorSignature)
	order.PutUint32(b[124:], crc32.Checksum(b[:124], table))
	return b
}

// DecodeMarker decodes one live marker. A backup always uses DecodeFrontier.
func DecodeMarker(b []byte, enabled bool) (frontier Frontier, anchored bool, err error) {
	if enabled && len(b) >= 8 && string(b[:8]) == anchorSignature {
		f, err := decodeFrontierBody(b)
		return f, true, err
	}
	f, err := DecodeFrontier(b)
	return f, false, err
}

// Selector binds a complete logical frontier to the exact active DATA prefix.
type Selector struct {
	Current Frontier
	Digest  [sha256.Size]byte
}

func EncodeSelector(s Selector) []byte {
	b := make([]byte, SelectorBytes)
	copy(b, EncodeFrontier(s.Current))
	copy(b[FrontierBytes:], s.Digest[:])
	order.PutUint32(b[SelectorBytes-4:], crc32.Checksum(b[:SelectorBytes-4], table))
	return b
}

func DecodeSelector(b []byte, anchor Frontier) (Selector, error) {
	if len(b) != SelectorBytes || order.Uint32(b[SelectorBytes-4:]) != crc32.Checksum(b[:SelectorBytes-4], table) {
		return Selector{}, bad("active end selector length or checksum")
	}
	f, err := DecodeFrontier(b[:FrontierBytes])
	if err != nil || f.UUID != anchor.UUID || f.ActiveID != anchor.ActiveID ||
		f.ManifestID != anchor.ManifestID || f.ManifestDigest != anchor.ManifestDigest {
		return Selector{}, bad("active end selector identity")
	}
	if f != anchor && (f.PublicationGeneration <= anchor.PublicationGeneration ||
		f.LastUserSequence <= anchor.LastUserSequence || f.ActiveCommittedEndOffset <= anchor.ActiveCommittedEndOffset) {
		return Selector{}, bad("active end selector bounds")
	}
	return Selector{Current: f, Digest: [sha256.Size]byte(b[FrontierBytes:])}, nil
}

package format

import (
	"errors"
	"testing"
)

func TestSelectorRequiresCheckedIdentityAndMonotoneBounds(t *testing.T) {
	a := Frontier{UUID: [16]byte{1}, PublicationGeneration: 2, ManifestID: 3, ManifestDigest: [32]byte{4}, ActiveID: 5, ActiveCommittedEndOffset: 256, LastUserSequence: 2}
	b := EncodeAnchor(a)
	if _, _, err := DecodeMarker(b, false); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("ordinary opener accepted anchor: %v", err)
	}
	if _, err := DecodeFrontier(b); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("backup accepted anchor: %v", err)
	}
	if f, active, err := DecodeMarker(b, true); f != a || !active || err != nil {
		t.Fatalf("anchor round trip: %+v %v %v", f, active, err)
	}
	b[87] ^= 1
	if _, _, err := DecodeMarker(b, true); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("accepted damaged anchor: %v", err)
	}
	next := a
	next.PublicationGeneration++
	next.ActiveCommittedEndOffset += 100
	next.LastUserSequence++
	for _, f := range []Frontier{a, next} {
		s := Selector{Current: f, Digest: [32]byte{8}}
		raw := EncodeSelector(s)
		if got, err := DecodeSelector(raw, a); err != nil || got != s {
			t.Fatalf("selector round trip: %+v %v", got, err)
		}
		for i := range raw {
			raw[i] ^= 1
			if _, err := DecodeSelector(raw, a); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("accepted damaged byte %d: %v", i, err)
			}
			raw[i] ^= 1
		}
	}
	for name, damage := range map[string]func(*Frontier){
		"database":       func(f *Frontier) { f.UUID[0]++ },
		"catalog":        func(f *Frontier) { f.ManifestID++ },
		"catalog digest": func(f *Frontier) { f.ManifestDigest[0]++ },
		"active":         func(f *Frontier) { f.ActiveID++ },
		"generation":     func(f *Frontier) { f.PublicationGeneration-- },
		"end":            func(f *Frontier) { f.ActiveCommittedEndOffset = a.ActiveCommittedEndOffset },
		"sequence":       func(f *Frontier) { f.LastUserSequence-- },
		"rollback":       func(f *Frontier) { f.LastUserSequence = 1 },
	} {
		changed := next
		damage(&changed)
		if _, err := DecodeSelector(EncodeSelector(Selector{Current: changed}), a); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("accepted changed %s: %v", name, err)
		}
	}
}

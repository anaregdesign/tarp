package storage

import (
	"encoding/base32"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/anaregdesign/tarp/internal/format"
	"github.com/anaregdesign/tarp/internal/platform"
	"github.com/anaregdesign/tarp/internal/publication"
)

// A rename changes the selected frontier or anchor in one directory
// transaction. Nothing in the marker inode changes.
var markerEncoding = base32.StdEncoding.WithPadding(base32.NoPadding)

func markerName(f format.Frontier) string {
	return markerEncoding.EncodeToString(format.EncodeFrontier(f))
}

// readCurrent is only for live images. A portable BACKUP has its own regular
// CURRENT file and never passes through the live database opener.
func readCurrent(path string) ([]byte, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if st.Mode().IsRegular() {
		return nil, format.ErrUnsupported
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("%w: CURRENT is not a directory", ErrCorrupt)
	}
	dir, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	names, err := dir.Readdirnames(2)
	if err == io.EOF {
		err = nil
	}
	if err := errors.Join(err, dir.Close()); err != nil {
		return nil, err
	}
	if len(names) != 1 || len(names[0]) != markerEncoding.EncodedLen(format.FrontierBytes) {
		return nil, fmt.Errorf("%w: expected one CURRENT marker", ErrCorrupt)
	}
	name := names[0]
	b, err := markerEncoding.DecodeString(name)
	if err != nil || markerEncoding.EncodeToString(b) != name {
		return nil, fmt.Errorf("%w: noncanonical CURRENT marker", ErrCorrupt)
	}
	marker, err := os.Lstat(filepath.Join(path, name))
	if err != nil {
		return nil, err
	}
	if !marker.Mode().IsRegular() || marker.Size() != 0 {
		return nil, fmt.Errorf("%w: invalid CURRENT marker", ErrCorrupt)
	}
	return b, nil
}

// createCurrent builds a private directory. The caller must publish and
// synchronize its parent before making the database available.
func createCurrent(fs *IO, path string, candidate format.Frontier, point string) error {
	if err := os.Mkdir(path, 0700); err != nil {
		return err
	}
	if err := fs.NewFile(filepath.Join(path, markerName(candidate)), nil, point+".marker"); err != nil {
		return err
	}
	return fs.SyncDir(path, point+".stage.dirsync")
}

// The initial base and DATA files are durable before this call. A cut before
// the rename cannot leave a partially constructed CURRENT in the live layout.
func (s *Store) initializeCurrent(candidate format.Frontier) error {
	stage := filepath.Join(s.Dir, ".tarp-init")
	if err := createCurrent(s.IO, stage, candidate, "current"); err != nil {
		return fault("current.create", publication.NotApplied, true, err)
	}
	if err := s.IO.Do("current.rename", func() error {
		return platform.RenameNoReplace(stage, filepath.Join(s.Dir, "CURRENT"))
	}); err != nil {
		return fault("current.rename", publication.Unknown, true, err)
	}
	if err := s.IO.SyncDir(s.Dir, "current.dirsync"); err != nil {
		return fault("current.dirsync", publication.Unknown, true, err)
	}
	s.Current = candidate
	return nil
}

// The writer gate protects the old frontier. Open the directory before the
// rename so even a descriptor limit failure has a known, unpublished outcome.
func (s *Store) publishFor(candidate format.Frontier, actor string) error {
	if s.Current.PublicationGeneration == 0 {
		return s.initializeCurrent(candidate)
	}
	return s.publishMarker(candidate, actor, false)
}

func (s *Store) publishMarker(candidate format.Frontier, actor string, activate bool) error {
	path := filepath.Join(s.Dir, "CURRENT")
	var dir *os.File
	if err := s.IO.Do(actor+"current.open", func() (err error) {
		dir, err = os.Open(path)
		return err
	}); err != nil {
		if dir != nil {
			err = errors.Join(err, dir.Close())
		}
		return fault("current.open", publication.NotApplied, true, err)
	}
	var nextAnchor *format.Frontier
	if activate {
		nextAnchor = &candidate
	}
	old := filepath.Join(path, selectedName(s.Current, s.anchor))
	next := filepath.Join(path, selectedName(candidate, nextAnchor))
	if err := s.IO.Do(actor+"current.rename", func() error {
		// Online repair checks root identity without taking the writer gate.
		// It must not enumerate the marker during the rename.
		s.markerMu.Lock()
		defer s.markerMu.Unlock()
		return platform.RenameNoReplace(old, next)
	}); err != nil {
		return fault("current.rename", publication.Unknown, true, errors.Join(err, dir.Close()))
	}
	if err := errors.Join(s.IO.Sync(dir, actor+"current.dirsync"), dir.Close()); err != nil {
		return fault("current.dirsync", publication.Unknown, true, err)
	}
	s.Current, s.anchor = candidate, nextAnchor
	return nil
}

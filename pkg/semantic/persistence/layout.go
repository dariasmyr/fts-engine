package persistence

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

const (
	currentFileName        = "CURRENT"
	lockFileName           = "LOCK"
	objectsDirectory       = "objects"
	segmentsDirectory      = "segments"
	generationsDirectory   = "generations"
	storedVectorsFileName  = "vectors.bin"
	storedGraphFileName    = "graph.bin"
	storedManifestFileName = "manifest.bin"
	storedMetadataFileName = "index-metadata.bin"
)

type layout struct {
	root, objects, segments, generations, current, lock string
}

func newLayout(dst string) layout {
	objects := filepath.Join(dst, objectsDirectory)
	return layout{
		root: dst, objects: objects,
		segments:    filepath.Join(objects, segmentsDirectory),
		generations: filepath.Join(dst, generationsDirectory),
		current:     filepath.Join(dst, currentFileName), lock: filepath.Join(dst, lockFileName),
	}
}

func (l layout) segment(objectID string) string { return filepath.Join(l.segments, objectID) }
func (l layout) generation(id uint64) string    { return filepath.Join(l.generations, generationName(id)) }
func (l layout) manifest(id uint64) string {
	return filepath.Join(l.generation(id), storedManifestFileName)
}
func (l layout) metadata(id uint64) string {
	return filepath.Join(l.generation(id), storedMetadataFileName)
}

func (l layout) prepareLayout() (bool, error) {
	rootCreated := false
	if info, err := os.Lstat(l.root); errors.Is(err, os.ErrNotExist) {
		if err := validateDirectory(filepath.Dir(l.root)); err != nil {
			return false, err
		}
		if err := os.Mkdir(l.root, 0o700); err != nil {
			return false, err
		}
		rootCreated = true
	} else if err != nil {
		return false, err
	} else if info.Mode()&os.ModeSymlink != 0 {
		return false, ErrSymlink
	} else if !info.IsDir() {
		return false, ErrCorrupt
	}
	for _, path := range []string{l.root, l.objects, l.segments, l.generations} {
		if err := ensureDirectory(path); err != nil {
			return false, err
		}
	}
	return rootCreated, nil
}

func (l layout) validate() error {
	for _, path := range []string{l.root, l.objects, l.segments, l.generations} {
		if err := validateDirectory(path); err != nil {
			return err
		}
	}
	return nil
}

func (l layout) ensureContained(path string) error {
	relative, err := filepath.Rel(l.root, path)
	if err != nil || relative == ".." || filepath.IsAbs(relative) ||
		(len(relative) >= 3 && relative[:3] == ".."+string(filepath.Separator)) {
		return ErrPathEscape
	}
	return nil
}

func ensureDirectory(path string) error {
	if err := os.Mkdir(path, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return validateDirectory(path)
}

func validateDirectory(path string) error {
	return mapPersistFSError(fsio.ValidateDirectory(path))
}

func generationName(id uint64) string { return fmt.Sprintf("%020d", id) }

func parseGenerationName(name string) (uint64, bool) {
	if len(name) != len(generationName(1)) {
		return 0, false
	}
	id, err := strconv.ParseUint(name, 10, 64)
	return id, err == nil && id != 0 && name == generationName(id)
}

func (d *lockedDirectory) syncLayout(ctx context.Context) error {
	l := d.layout
	for _, path := range []string{l.segments, l.objects, l.generations, l.root} {
		if err := fsio.SyncDirectory(path); err != nil {
			return err
		}
	}
	// A previous attempt may have created root but failed to sync its parent.
	if err := d.checkpoints.before(ctx, checkpointSyncParent); err != nil {
		return err
	}
	return fsio.SyncDirectory(filepath.Dir(filepath.Clean(l.root)))
}

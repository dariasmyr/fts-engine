package storagefiles

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
)

const (
	CurrentFileName      = "CURRENT"
	LockFileName         = "LOCK"
	ObjectsDirectory     = "objects"
	SegmentsDirectory    = "segments"
	GenerationsDirectory = "generations"
	VectorsFileName      = "vectors.bin"
	GraphFileName        = "graph.bin"
	ManifestFileName     = "manifest.bin"
	MetadataFileName     = "index-metadata.bin"
)

type Layout struct {
	Root, Objects, Segments, Generations, Current, Lock string
}

func NewLayout(root string) Layout {
	objects := filepath.Join(root, ObjectsDirectory)
	return Layout{
		Root: root, Objects: objects,
		Segments:    filepath.Join(objects, SegmentsDirectory),
		Generations: filepath.Join(root, GenerationsDirectory),
		Current:     filepath.Join(root, CurrentFileName), Lock: filepath.Join(root, LockFileName),
	}
}

func (l Layout) Segment(objectID string) string { return filepath.Join(l.Segments, objectID) }
func (l Layout) Generation(id uint64) string    { return filepath.Join(l.Generations, generationName(id)) }
func (l Layout) Manifest(id uint64) string      { return filepath.Join(l.Generation(id), ManifestFileName) }
func (l Layout) Metadata(id uint64) string      { return filepath.Join(l.Generation(id), MetadataFileName) }

func (l Layout) Prepare() (bool, error) {
	rootCreated := false
	if info, err := os.Lstat(l.Root); errors.Is(err, os.ErrNotExist) {
		if err := ValidateDirectory(filepath.Dir(l.Root)); err != nil {
			return false, err
		}
		if err := os.Mkdir(l.Root, 0o700); err != nil {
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
	for _, path := range []string{l.Root, l.Objects, l.Segments, l.Generations} {
		if err := ensureDirectory(path); err != nil {
			return false, err
		}
	}
	return rootCreated, nil
}

func (l Layout) Validate() error {
	for _, path := range []string{l.Root, l.Objects, l.Segments, l.Generations} {
		if err := ValidateDirectory(path); err != nil {
			return err
		}
	}
	return nil
}

func (l Layout) EnsureContained(path string) error {
	relative, err := filepath.Rel(l.Root, path)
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
	return ValidateDirectory(path)
}

func ValidateDirectory(path string) error {
	return MapPersistFSError(persistfs.ValidateDirectory(path), ErrCorrupt)
}

func generationName(id uint64) string { return fmt.Sprintf("%020d", id) }

func ParseGenerationName(name string) (uint64, bool) {
	if len(name) != len(generationName(1)) {
		return 0, false
	}
	id, err := strconv.ParseUint(name, 10, 64)
	return id, err == nil && id != 0 && name == generationName(id)
}

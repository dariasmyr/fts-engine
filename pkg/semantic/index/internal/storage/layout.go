// Package storage owns the semantic store layout and its filesystem conventions.
package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

const (
	currentFileName      = "CURRENT"
	lockFileName         = "LOCK"
	objectsDirectory     = "objects"
	segmentsDirectory    = "segments"
	generationsDirectory = "generations"
	VectorsFileName      = "vectors.bin"
	GraphFileName        = "graph.bin"
	ManifestFileName     = "manifest.bin"
	MetadataFileName     = "index-metadata.bin"
)

// Layout names the files and directories under a semantic store root.
type Layout struct {
	Root, Segments, Generations, Current, Lock string
	objects                                    string
}

func NewLayout(dst string) Layout {
	objects := filepath.Join(dst, objectsDirectory)
	return Layout{
		Root:        dst,
		objects:     objects,
		Segments:    filepath.Join(objects, segmentsDirectory),
		Generations: filepath.Join(dst, generationsDirectory),
		Current:     filepath.Join(dst, currentFileName),
		Lock:        filepath.Join(dst, lockFileName),
	}
}

func (l Layout) Segment(objectID string) string { return filepath.Join(l.Segments, objectID) }
func (l Layout) Generation(id uint64) string    { return filepath.Join(l.Generations, generationName(id)) }
func (l Layout) Manifest(id uint64) string {
	return filepath.Join(l.Generation(id), ManifestFileName)
}
func (l Layout) Metadata(id uint64) string {
	return filepath.Join(l.Generation(id), MetadataFileName)
}

// Prepare creates missing directories and reports whether it created the root.
func (l Layout) Prepare() (bool, error) {
	rootCreated := false
	if info, err := os.Lstat(l.Root); errors.Is(err, os.ErrNotExist) {
		if err := fsio.ValidateDirectory(filepath.Dir(l.Root)); err != nil {
			return false, err
		}
		if err := os.Mkdir(l.Root, 0o700); err != nil {
			return false, err
		}
		rootCreated = true
	} else if err != nil {
		return false, err
	} else if info.Mode()&os.ModeSymlink != 0 {
		return false, fsio.ErrSymlink
	} else if !info.IsDir() {
		return false, fsio.ErrNotDirectory
	}
	for _, path := range []string{l.Root, l.objects, l.Segments, l.Generations} {
		if err := ensureDirectory(path); err != nil {
			return false, err
		}
	}
	return rootCreated, nil
}

func (l Layout) Validate() error {
	for _, path := range []string{l.Root, l.objects, l.Segments, l.Generations} {
		if err := fsio.ValidateDirectory(path); err != nil {
			return err
		}
	}
	return nil
}

// Contains checks lexical containment only. Validate directories separately.
func (l Layout) Contains(path string) bool {
	relative, err := filepath.Rel(l.Root, path)
	if err != nil || relative == ".." || filepath.IsAbs(relative) ||
		(len(relative) >= 3 && relative[:3] == ".."+string(filepath.Separator)) {
		return false
	}
	return true
}

func ensureDirectory(path string) error {
	if err := os.Mkdir(path, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return fsio.ValidateDirectory(path)
}

func generationName(id uint64) string { return fmt.Sprintf("%020d", id) }

func ParseGenerationName(name string) (uint64, bool) {
	if len(name) != len(generationName(1)) {
		return 0, false
	}
	id, err := strconv.ParseUint(name, 10, 64)
	return id, err == nil && id != 0 && name == generationName(id)
}

// GenerationIDs lists canonical names in numeric order, without opening them.
func (l Layout) GenerationIDs() ([]uint64, error) {
	entries, err := os.ReadDir(l.Generations)
	if err != nil {
		return nil, err
	}
	ids := make([]uint64, 0, len(entries))
	for _, entry := range entries {
		if id, ok := ParseGenerationName(entry.Name()); ok {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// SyncDirectories syncs children before the root. The caller syncs its parent.
func (l Layout) SyncDirectories() error {
	for _, path := range []string{l.Segments, l.objects, l.Generations, l.Root} {
		if err := fsio.SyncDirectory(path); err != nil {
			return err
		}
	}
	return nil
}

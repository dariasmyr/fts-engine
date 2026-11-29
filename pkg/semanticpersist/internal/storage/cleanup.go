package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

type RemovalCounts struct {
	RemovedGenerations      int
	RemovedSegmentObjects   int
	RemovedTemporaryEntries int
}

func RemoveUnretained(ctx context.Context, l storagefiles.Layout, retained map[uint64]struct{}, reachable map[string]struct{}) (result RemovalCounts, err error) {
	dirtyDirectories := make(map[string]struct{})
	defer func() {
		paths := make([]string, 0, len(dirtyDirectories))
		for path := range dirtyDirectories {
			paths = append(paths, path)
		}
		sort.Strings(paths)
		for _, path := range paths {
			err = errors.Join(err, persistfs.SyncDirectory(path))
		}
	}()
	entries, err := os.ReadDir(l.Generations)
	if err != nil {
		return result, err
	}
	generationTargets := make([]string, 0)
	for _, entry := range entries {
		name := entry.Name()
		if id, ok := storagefiles.ParseGenerationName(name); ok {
			if _, keep := retained[id]; !keep {
				generationTargets = append(generationTargets, filepath.Join(l.Generations, name))
			}
			continue
		}
		if recognizedTempName(name, ".tmp-gen-") {
			generationTargets = append(generationTargets, filepath.Join(l.Generations, name))
		}
	}

	segmentEntries, err := os.ReadDir(l.Segments)
	if err != nil {
		return result, err
	}
	segmentTargets := make([]string, 0)
	for _, entry := range segmentEntries {
		name := entry.Name()
		if segment.ValidObjectID(name) {
			if _, keep := reachable[name]; !keep {
				segmentTargets = append(segmentTargets, filepath.Join(l.Segments, name))
			}
			continue
		}
		if recognizedTempName(name, ".tmp-seg-") {
			segmentTargets = append(segmentTargets, filepath.Join(l.Segments, name))
		}
	}

	rootEntries, err := os.ReadDir(l.Root)
	if err != nil {
		return result, err
	}
	rootTemps := make([]string, 0)
	for _, entry := range rootEntries {
		if recognizedTempName(entry.Name(), ".tmp-current-") || recognizedTempName(entry.Name(), ".tmp-current-replace-") {
			rootTemps = append(rootTemps, filepath.Join(l.Root, entry.Name()))
		}
	}

	for _, path := range generationTargets {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		removed, err := removeKnownContainer(path, map[string]struct{}{storagefiles.ManifestFileName: {}, storagefiles.MetadataFileName: {}})
		if err != nil {
			return result, err
		}
		if removed {
			dirtyDirectories[l.Generations] = struct{}{}
			if strings.HasPrefix(filepath.Base(path), ".tmp-gen-") {
				result.RemovedTemporaryEntries++
			} else {
				result.RemovedGenerations++
			}
		}
	}
	for _, path := range segmentTargets {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		removed, err := removeKnownContainer(path, map[string]struct{}{storagefiles.VectorsFileName: {}, storagefiles.GraphFileName: {}})
		if err != nil {
			return result, err
		}
		if removed {
			dirtyDirectories[l.Segments] = struct{}{}
			if strings.HasPrefix(filepath.Base(path), ".tmp-seg-") {
				result.RemovedTemporaryEntries++
			} else {
				result.RemovedSegmentObjects++
			}
		}
	}
	for _, path := range rootTemps {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		removed, err := removeKnownRegularFile(path)
		if err != nil {
			return result, err
		}
		if removed {
			dirtyDirectories[l.Root] = struct{}{}
			result.RemovedTemporaryEntries++
		}
	}

	return result, nil
}
func recognizedTempName(name, prefix string) bool {
	return strings.HasPrefix(name, prefix) && len(name) > len(prefix)
}

func removeKnownContainer(path string, allowed map[string]struct{}) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return false, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if _, ok := allowed[entry.Name()]; !ok {
			return false, nil
		}
		childInfo, err := os.Lstat(filepath.Join(path, entry.Name()))
		if err != nil {
			return false, err
		}
		if childInfo.Mode()&os.ModeSymlink != 0 || !childInfo.Mode().IsRegular() {
			return false, nil
		}
	}
	for _, entry := range entries {
		if err := os.Remove(filepath.Join(path, entry.Name())); err != nil {
			return false, errors.Join(err, persistfs.SyncDirectory(path))
		}
	}
	if err := persistfs.SyncDirectory(path); err != nil {
		return false, err
	}
	if err := os.Remove(path); err != nil {
		return false, err
	}
	return true, nil
}

func removeKnownRegularFile(path string) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return false, nil
	}
	if err := os.Remove(path); err != nil {
		return false, err
	}
	return true, nil
}

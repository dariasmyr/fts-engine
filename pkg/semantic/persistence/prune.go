package persistence

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Prune removes generations outside the retention set, segment objects not
// reachable from any retained manifest, and recognized save temporary entries.
// It holds the operation lock throughout. Unknown entries and symlinks are never removed.
func Prune(ctx context.Context, dst string, options PruneOptions) (PruneResult, error) {
	cfg, err := newSettings(options.Limits)
	if err != nil {
		return PruneResult{}, err
	}
	if ctx == nil {
		return PruneResult{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return PruneResult{}, err
	}
	if dst == "" || options.RetainGenerations <= 0 {
		return PruneResult{}, ErrCorrupt
	}
	return withLockedDirectory(dst, requireExisting, cfg, func(operation *lockedDirectory) (PruneResult, error) {
		return pruneLocked(ctx, operation, options.RetainGenerations)
	})
}

func pruneLocked(ctx context.Context, operation *lockedDirectory, retainGenerations int) (PruneResult, error) {
	var result PruneResult

	current, err := readCurrentGeneration(ctx, operation.layout, operation.limits)
	if err != nil {
		return result, err
	}
	if err := index.ValidateMetadata(ctx, current.metadata.IndexMetadata); err != nil {
		return result, mapDomainError(err)
	}
	// Objects are immutable while the root is locked. Only remember successful
	// verification (including sync), and never carry it across operations.
	var verified map[manifestcodec.SegmentRef]struct{}
	if retainGenerations > 1 {
		verified = make(map[manifestcodec.SegmentRef]struct{})
	}
	if err := verifyPruneSegments(ctx, operation, current.manifest.Segments, verified); err != nil {
		return result, corruptMissingReference(err)
	}

	ids, err := generationIDs(operation.layout)
	if err != nil {
		return result, err
	}
	slices.SortFunc(ids, func(a, b uint64) int {
		switch {
		case a > b:
			return -1
		case a < b:
			return 1
		default:
			return 0
		}
	})

	retained := map[uint64]struct{}{current.manifest.GenerationID: {}}
	reachable := make(map[string]struct{})
	addReachable(reachable, current.manifest)
	for _, id := range ids {
		if len(retained) >= retainGenerations || id >= current.manifest.GenerationID {
			continue
		}
		persisted, openErr := readGeneration(ctx, operation.layout, operation.limits, id, nil)
		if openErr == nil {
			openErr = mapDomainError(index.ValidateMetadata(ctx, persisted.metadata.IndexMetadata))
		}
		if openErr == nil {
			openErr = verifyPruneSegments(ctx, operation, persisted.manifest.Segments, verified)
		}
		if openErr == nil {
			retained[id] = struct{}{}
			addReachable(reachable, persisted.manifest)
			continue
		}
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		if !errors.Is(openErr, ErrCorrupt) {
			return result, openErr
		}
	}

	removed, err := removeUnretained(ctx, operation.layout, retained, reachable)
	return removed, err
}

func addReachable(reachable map[string]struct{}, manifest manifestcodec.Manifest) {
	for _, segment := range manifest.Segments {
		reachable[segment.SegmentDirName] = struct{}{}
	}
}

func verifyPruneSegments(ctx context.Context, operation *lockedDirectory, refs []manifestcodec.SegmentRef, verified map[manifestcodec.SegmentRef]struct{}) error {
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, ok := verified[ref]; ok {
			continue
		}
		if err := verifySegmentFiles(ctx, operation.layout, operation.limits, ref, verifyAndSync); err != nil {
			return err
		}
		if verified != nil {
			verified[ref] = struct{}{}
		}
	}
	return nil
}

// PruneResult reports entries completely removed by Prune.
type PruneResult struct {
	RemovedGenerations      int
	RemovedSegmentObjects   int
	RemovedTemporaryEntries int
}

func removeUnretained(ctx context.Context, layout layout, retained map[uint64]struct{}, reachable map[string]struct{}) (result PruneResult, err error) {
	l := layout
	dirtyDirectories := make(map[string]struct{})
	defer func() {
		paths := make([]string, 0, len(dirtyDirectories))
		for path := range dirtyDirectories {
			paths = append(paths, path)
		}
		sort.Strings(paths)
		for _, path := range paths {
			err = errors.Join(err, fsio.SyncDirectory(path))
		}
	}()
	entries, err := os.ReadDir(l.generations)
	if err != nil {
		return result, err
	}
	generationTargets := make([]string, 0)
	for _, entry := range entries {
		name := entry.Name()
		if id, ok := parseGenerationName(name); ok {
			if _, keep := retained[id]; !keep {
				generationTargets = append(generationTargets, filepath.Join(l.generations, name))
			}
			continue
		}
		if recognizedTempName(name, ".tmp-gen-") {
			generationTargets = append(generationTargets, filepath.Join(l.generations, name))
		}
	}

	segmentEntries, err := os.ReadDir(l.segments)
	if err != nil {
		return result, err
	}
	segmentTargets := make([]string, 0)
	for _, entry := range segmentEntries {
		name := entry.Name()
		if validObjectID(name) {
			if _, keep := reachable[name]; !keep {
				segmentTargets = append(segmentTargets, filepath.Join(l.segments, name))
			}
			continue
		}
		if recognizedTempName(name, ".tmp-seg-") {
			segmentTargets = append(segmentTargets, filepath.Join(l.segments, name))
		}
	}

	rootEntries, err := os.ReadDir(l.root)
	if err != nil {
		return result, err
	}
	rootTemps := make([]string, 0)
	for _, entry := range rootEntries {
		if recognizedTempName(entry.Name(), ".tmp-current-") || recognizedTempName(entry.Name(), ".tmp-current-replace-") {
			rootTemps = append(rootTemps, filepath.Join(l.root, entry.Name()))
		}
	}

	for _, path := range generationTargets {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		removed, err := removeKnownContainer(path, map[string]struct{}{storedManifestFileName: {}, storedMetadataFileName: {}})
		if err != nil {
			return result, err
		}
		if removed {
			dirtyDirectories[l.generations] = struct{}{}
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
		removed, err := removeKnownContainer(path, map[string]struct{}{storedVectorsFileName: {}, storedGraphFileName: {}})
		if err != nil {
			return result, err
		}
		if removed {
			dirtyDirectories[l.segments] = struct{}{}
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
			dirtyDirectories[l.root] = struct{}{}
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
			return false, errors.Join(err, fsio.SyncDirectory(path))
		}
	}
	if err := fsio.SyncDirectory(path); err != nil {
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

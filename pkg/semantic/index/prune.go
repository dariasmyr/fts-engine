package index

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
)

// Prune removes generations outside the retention set, segment objects not
// reachable from any retained manifest, and recognized save temporary entries.
// It holds the operation lock throughout. Unknown entries and symlinks are never removed.
func Prune(ctx context.Context, dst string, options PruneOptions) (PruneResult, error) {
	cfg, err := loadSettings(ctx, dst, options.Limits)
	if err != nil {
		return PruneResult{}, err
	}
	if options.RetainGenerations <= 0 {
		return PruneResult{}, fmt.Errorf("%w: RetainGenerations=%d must be positive", os.ErrInvalid, options.RetainGenerations)
	}
	return withLockedDirectory(dst, requireExisting, cfg, func(operation *lockedDirectory) (PruneResult, error) {
		return operation.prune(ctx, options.RetainGenerations)
	})
}

func (d *lockedDirectory) prune(ctx context.Context, retainGenerations int) (PruneResult, error) {
	var result PruneResult

	current, err := readCurrentGeneration(ctx, d.layout, d.limits)
	if err != nil {
		return result, err
	}
	if err := validateMetadata(ctx, current.metadata.indexMetadata); err != nil {
		return result, mapDomainError(err)
	}
	// Objects are immutable while the root is locked. Never carry verification
	// across operations.
	var verified map[manifestcodec.SegmentRef]struct{}
	if retainGenerations > 1 {
		verified = make(map[manifestcodec.SegmentRef]struct{})
	}
	if err := d.verifyPruneSegments(ctx, current.manifest.Segments, verified); err != nil {
		return result, err
	}

	retained := map[uint64]struct{}{current.manifest.GenerationID: {}}
	reachable := make(map[string]struct{})
	addReachable(reachable, current.manifest)
	child := current.manifest
	for len(retained) < retainGenerations && child.ParentGenerationID != 0 {
		id := child.ParentGenerationID
		// Earlier pruning can truncate history. A present directory with
		// missing files, in contrast, is damaged, not a history boundary.
		if _, err := os.Lstat(d.layout.Generation(id)); errors.Is(err, os.ErrNotExist) {
			break
		} else if err != nil {
			return result, err
		}
		parent, err := readGeneration(ctx, d.layout, d.limits, id)
		if err != nil {
			return result, corruptMissingReference(err)
		}
		if parent.manifestRef.SHA256 != child.ParentManifestHash {
			return result, fmt.Errorf("%w: generation %d references a different manifest for parent %d", ErrCorrupt, child.GenerationID, id)
		}
		if err := checkSameIndex(current.metadata, parent.metadata.ID, parent.metadata.Config, parent.metadata.Pipeline); err != nil {
			return result, fmt.Errorf("%w: parent generation %d: %w", ErrCorrupt, parent.manifest.GenerationID, err)
		}
		if err := validateMetadata(ctx, parent.metadata.indexMetadata); err != nil {
			return result, mapDomainError(err)
		}
		if err := d.verifyPruneSegments(ctx, parent.manifest.Segments, verified); err != nil {
			return result, err
		}
		retained[id] = struct{}{}
		addReachable(reachable, parent.manifest)
		child = parent.manifest
	}
	if err := d.confirmCurrent(ctx, current); err != nil {
		return result, err
	}
	return d.removeUnretained(ctx, retained, reachable)
}

func addReachable(reachable map[string]struct{}, manifest manifestcodec.Manifest) {
	for _, segment := range manifest.Segments {
		reachable[segment.SegmentDirName] = struct{}{}
	}
}

func (d *lockedDirectory) verifyPruneSegments(ctx context.Context, refs []manifestcodec.SegmentRef, verified map[manifestcodec.SegmentRef]struct{}) error {
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, ok := verified[ref]; ok {
			continue
		}
		if err := d.verifySegmentFiles(ctx, ref, verifyAndSync); err != nil {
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

func (d *lockedDirectory) removeUnretained(ctx context.Context, retained map[uint64]struct{}, reachable map[string]struct{}) (result PruneResult, err error) {
	l := d.layout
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
	entries, err := os.ReadDir(l.Generations)
	if err != nil {
		return result, err
	}
	generationTargets := make([]string, 0)
	for _, entry := range entries {
		name := entry.Name()
		if id, ok := storage.ParseGenerationName(name); ok {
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
		if validObjectID(name) {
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
		removed, err := removeKnownContainer(path, map[string]struct{}{storage.ManifestFileName: {}, storage.MetadataFileName: {}})
		if err != nil {
			return result, err
		}
		if !removed {
			// A directory with foreign entries still owns its objects. If
			// its references cannot be determined, stop before object GC.
			if id, ok := storage.ParseGenerationName(filepath.Base(path)); ok {
				left, err := readGeneration(ctx, l, d.limits, id)
				if err != nil {
					return result, corruptMissingReference(err)
				}
				addReachable(reachable, left.manifest)
			}
		} else {
			dirtyDirectories[l.Generations] = struct{}{}
			if strings.HasPrefix(filepath.Base(path), ".tmp-gen-") {
				result.RemovedTemporaryEntries++
			} else {
				result.RemovedGenerations++
			}
		}
	}
	// Sync even on retry: an earlier operation may have removed generations
	// without completing this barrier.
	if err := d.checkpoints.before(ctx, checkpointPruneGenerations); err != nil {
		return result, err
	}
	if err := fsio.SyncDirectory(l.Generations); err != nil {
		return result, err
	}
	delete(dirtyDirectories, l.Generations)
	for _, path := range segmentTargets {
		if _, keep := reachable[filepath.Base(path)]; keep {
			continue
		}
		if err := ctx.Err(); err != nil {
			return result, err
		}
		removed, err := removeKnownContainer(path, map[string]struct{}{storage.VectorsFileName: {}, storage.GraphFileName: {}})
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

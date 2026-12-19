package persistence

import (
	"context"
	"os"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func loadSnapshot(ctx context.Context, layout layout, limits Limits, persisted storedGeneration, representation vector.Representation) (index.Snapshot, error) {
	config := persisted.metadata.Config
	graphConfig := hnsw.Config{Build: config.Build, Search: config.Operational.SearchDefaults}
	metadata := persisted.metadata.IndexMetadata
	if len(metadata.Segments) != len(persisted.manifest.Segments) {
		return index.Snapshot{}, ErrCorrupt
	}
	metadata.Revision.Config.Representation = representation
	snapshot := index.Snapshot{Revision: metadata.Revision, Segments: make([]index.SegmentSnapshot, len(metadata.Segments))}
	for i, ref := range persisted.manifest.Segments {
		physical, err := getSegment(ctx, layout, limits, ref, graphConfig, representation)
		if err != nil {
			return index.Snapshot{}, err
		}
		snapshot.Segments[i] = index.SegmentSnapshot{SegmentMetadata: metadata.Segments[i], Index: physical}
	}
	return snapshot, nil
}

// StoredInfo is a detached copy of the immutable contract stored in CURRENT.
// Inspect validates metadata but does not open vector or HNSW segment objects.
type StoredInfo struct {
	Generation  Generation
	IndexID     index.IndexID
	IndexConfig index.Config
	Pipeline    encoding.PipelineContract
	HasPipeline bool
}

// Inspect reads and validates the current generation metadata without restoring
// the index or requiring an embedding client. It decodes the complete semantic
// state, so its cost grows with the stored rows even though it does not open
// vector or HNSW segment objects. Zero limit fields use DefaultLimits.
func Inspect(ctx context.Context, dst string, limits Limits) (StoredInfo, error) {
	cfg, err := loadSettings(ctx, dst, limits)
	if err != nil {
		return StoredInfo{}, err
	}
	return withLockedDirectory(dst, requireExisting, cfg, func(operation *lockedDirectory) (StoredInfo, error) {
		persisted, err := readCurrentGeneration(ctx, operation.layout, operation.limits)
		if err != nil {
			return StoredInfo{}, err
		}
		if err := index.ValidateMetadata(ctx, persisted.metadata.IndexMetadata); err != nil {
			return StoredInfo{}, mapDomainError(err)
		}
		return persisted.info(), nil
	})
}

func (persisted storedGeneration) info() StoredInfo {
	info := StoredInfo{
		Generation:  persisted.locator(),
		IndexID:     persisted.metadata.ID,
		IndexConfig: persisted.metadata.Config,
	}
	if persisted.metadata.Pipeline != nil {
		info.Pipeline = *persisted.metadata.Pipeline
		info.HasPipeline = true
	}
	return info
}

// restoreIndex reads the already selected generation under the operation lock.
func (d *lockedDirectory) restoreIndex(
	ctx context.Context,
	persisted storedGeneration,
	representation vector.Representation,
	options ...index.Option,
) (*index.Index, *segmentCache, error) {
	snapshot, err := loadSnapshot(ctx, d.layout, d.limits, persisted, representation)
	if err != nil {
		return nil, nil, corruptMissingReference(err)
	}
	restored, err := index.Restore(ctx, snapshot, options...)
	if err != nil {
		return nil, nil, mapDomainError(err)
	}
	root, _ := os.Stat(d.layout.root) // No filesystem identity means a cold cache.
	cache := newSegmentCache(root, persisted.manifestRef, snapshot.Segments, persisted.manifest.Segments)
	return restored, cache, nil
}

func loadSettings(ctx context.Context, dst string, limits Limits) (settings, error) {
	if ctx == nil {
		return settings{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return settings{}, err
	}
	if dst == "" {
		return settings{}, ErrCorrupt
	}
	return newSettings(limits)
}

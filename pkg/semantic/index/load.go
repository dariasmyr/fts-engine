package index

import (
	"context"
	"fmt"
	"os"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// restoreGeneration validates the same physical and logical state for Open and rollback.
// Only Open needs the segment handles to seed its reuse cache.
func (d *lockedDirectory) restoreGeneration(ctx context.Context, persisted storedGeneration, representation vector.Representation) (Index, []segmentSnapshot, error) {
	config := persisted.metadata.Config
	graphConfig := hnsw.Config{Build: config.Build, Search: config.Operational.SearchDefaults}
	metadata := persisted.metadata.indexMetadata
	if len(metadata.Segments) != len(persisted.manifest.Segments) {
		return Index{}, nil, ErrCorrupt
	}
	metadata.indexRevision.Config.Representation = representation
	snapshot := indexSnapshot{Revision: metadata.indexRevision, Segments: make([]segmentSnapshot, len(metadata.Segments))}
	for i, ref := range persisted.manifest.Segments {
		physical, err := getSegment(ctx, d.layout, d.limits, ref, graphConfig, representation)
		if err != nil {
			return Index{}, nil, fmt.Errorf("load generation %d segment %d: %w", persisted.manifest.GenerationID, metadata.Segments[i].ID, err)
		}
		snapshot.Segments[i] = segmentSnapshot{segmentMetadata: metadata.Segments[i], Index: physical}
	}
	restored, err := restore(ctx, snapshot)
	if err != nil {
		return Index{}, nil, mapDomainError(err)
	}
	return restored, snapshot.Segments, nil
}

// StoredInfo is a detached copy of the immutable contract stored in CURRENT.
// Inspect validates metadata but does not open vector or HNSW segment objects.
type StoredInfo struct {
	Generation  Generation
	IndexID     IndexID
	IndexConfig Config
	Pipeline    PipelineContract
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
		if err := validateMetadata(ctx, persisted.metadata.indexMetadata); err != nil {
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

func loadSettings(ctx context.Context, dst string, limits Limits) (settings, error) {
	if ctx == nil {
		return settings{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return settings{}, err
	}
	if dst == "" {
		return settings{}, fmt.Errorf("%w: empty storage path", os.ErrInvalid)
	}
	return newSettings(limits)
}

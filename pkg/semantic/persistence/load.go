package persistence

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func restoreIndex(ctx context.Context, operation *operation, persisted generationDescriptor) (*index.Index, error) {
	config := persisted.metadata.Config
	graphConfig := hnsw.Config{Build: config.Build, Search: config.Operational.SearchDefaults}
	metadata := persisted.metadata.IndexMetadata
	if len(metadata.Segments) != len(persisted.manifest.Segments) {
		return nil, ErrCorrupt
	}
	snapshot := index.Snapshot{Revision: metadata.Revision, Segments: make([]index.SegmentSnapshot, len(metadata.Segments))}
	for i, ref := range persisted.manifest.Segments {
		physical, err := operation.getSegment(ctx, metadata.Segments[i].ID, ref, graphConfig)
		if err != nil {
			return nil, err
		}
		snapshot.Segments[i] = index.SegmentSnapshot{SegmentMetadata: metadata.Segments[i], Index: physical}
	}
	restored, err := index.Restore(ctx, snapshot)
	return restored, mapDomainError(err)
}

// StoredInfo is a detached copy of the immutable contract stored in CURRENT.
// ReadCurrentMetadata validates metadata but does not open vector or HNSW segment objects.
type StoredInfo struct {
	Generation  Generation
	IndexID     index.IndexID
	IndexConfig index.Config
	Pipeline    service.PipelineConfig
	HasPipeline bool
}

// ReadCurrentMetadata reads and validates the current generation metadata without restoring
// the index or requiring an embedding client. It decodes the complete semantic
// state, so its cost grows with the stored rows even though it does not open
// vector or HNSW segment objects. Zero limit fields use DefaultLimits.
func ReadCurrentMetadata(ctx context.Context, root string, limits Limits) (StoredInfo, error) {
	cfg, err := loadSettings(ctx, root, limits)
	if err != nil {
		return StoredInfo{}, err
	}
	return withOperationResult(root, existing, cfg, func(operation *operation) (StoredInfo, error) {
		persisted, err := operation.readCurrentGeneration(ctx)
		if err != nil {
			return StoredInfo{}, err
		}
		if err := index.ValidateMetadata(ctx, persisted.metadata.IndexMetadata); err != nil {
			return StoredInfo{}, mapDomainError(err)
		}
		info := StoredInfo{
			Generation:  Generation{ID: persisted.id},
			IndexID:     persisted.metadata.ID,
			IndexConfig: persisted.metadata.Config,
		}
		if persisted.metadata.Pipeline != nil {
			info.Pipeline = *persisted.metadata.Pipeline
			info.HasPipeline = true
		}
		return info, nil
	})
}

// Loaded is the current index or model-backed service and its generation token.
// Exactly one of Index and Service is set on success. Model-backed loads do not
// expose the mutable raw index.
type Loaded struct {
	Index      *index.Index
	Service    *service.Service
	Generation Generation
}

// Load restores CURRENT under one operation lock. If a client is supplied,
// Load checks its model before reading the segment objects and binds it to
// the restored index. Wire and header validation runs before the model check;
// semantic row checks (including references on stale rows) run once during
// index reconstruction, after reading the segment objects.
func Load(ctx context.Context, root string, options LoadOptions) (Loaded, error) {
	cfg, err := loadSettings(ctx, root, options.Limits)
	if err != nil {
		return Loaded{}, err
	}
	client := options.Client
	var model embedding.Model
	if client != nil {
		model = client.Model()
		if model.Validate() != nil {
			return Loaded{}, service.ErrModelServiceUnavailable
		}
	}

	var proof *generationProof
	loaded, err := withOperationResult(root, existing, cfg, func(operation *operation) (Loaded, error) {
		persisted, err := operation.readCurrentGeneration(ctx)
		if err != nil {
			return Loaded{}, err
		}
		pipeline := persisted.metadata.Pipeline
		if client != nil && (pipeline == nil || pipeline.Model != model) {
			return Loaded{}, service.ErrModelServiceUnavailable
		}
		proof = options.Reuse.begin(root, persisted.metadata.ID)
		if proof != nil {
			proof.manifest = persisted.manifestRef
			operation.loading = proof
		}
		index, err := restoreIndex(ctx, operation, persisted)
		if err != nil {
			return Loaded{}, corruptMissingReference(err)
		}
		generation := Generation{ID: persisted.id}
		if client == nil {
			return Loaded{Index: index, Generation: generation}, nil
		}
		svc, err := service.Restore(index, client, *pipeline)
		if err != nil {
			return Loaded{}, err
		}
		return Loaded{Service: svc, Generation: generation}, nil
	})
	// Closing the operation can fail even if reconstruction succeeded.
	options.Reuse.finish(proof, err)
	// Do not return a loaded index together with that error.
	if err != nil {
		return Loaded{}, err
	}
	return loaded, nil
}

func loadSettings(ctx context.Context, root string, limits Limits) (settings, error) {
	if ctx == nil {
		return settings{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return settings{}, err
	}
	if root == "" {
		return settings{}, ErrCorrupt
	}
	return newSettings(limits)
}

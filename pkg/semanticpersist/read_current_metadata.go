package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
)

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
	return storage.WithOperationResult(root, storage.Existing, cfg, func(operation *storage.Operation) (StoredInfo, error) {
		persisted, err := operation.ReadCurrentGeneration(ctx)
		if err != nil {
			return StoredInfo{}, err
		}
		if err := index.ValidateMetadata(ctx, persisted.Metadata.IndexMetadata); err != nil {
			return StoredInfo{}, storage.MapDomainError(err)
		}
		info := StoredInfo{
			Generation:  Generation{ID: persisted.ID},
			IndexID:     persisted.Metadata.ID,
			IndexConfig: persisted.Metadata.Config,
		}
		if persisted.Metadata.Pipeline != nil {
			info.Pipeline = *persisted.Metadata.Pipeline
			info.HasPipeline = true
		}
		return info, nil
	})
}

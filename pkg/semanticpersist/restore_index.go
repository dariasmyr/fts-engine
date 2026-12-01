package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func restoreIndex(ctx context.Context, operation *storage.Operation, persisted storage.Descriptor) (*index.Index, error) {
	config := persisted.Metadata.Config
	graphConfig := hnsw.Config{Build: config.Build, Search: config.Operational.SearchDefaults}
	segmentIndexes := make([]*hnsw.Index, len(persisted.Manifest.Segments))
	for i, ref := range persisted.Manifest.Segments {
		physical, err := operation.ReadSegment(ctx, ref, graphConfig)
		if err != nil {
			return nil, err
		}
		segmentIndexes[i] = physical
	}
	restored, err := index.Restore(ctx, persisted.Metadata.IndexMetadata, segmentIndexes)
	return restored, storage.MapDomainError(err)
}

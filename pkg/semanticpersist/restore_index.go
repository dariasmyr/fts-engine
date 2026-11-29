package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/generationstore"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func restoreIndex(ctx context.Context, persisted generationstore.Descriptor, store segment.Store) (*index.Index, error) {
	config := persisted.Metadata.Config
	graphConfig := hnsw.Config{Build: config.Build, Search: config.Operational.SearchDefaults}
	segmentIndexes := make([]*hnsw.Index, len(persisted.Manifest.Segments))
	for i, ref := range persisted.Manifest.Segments {
		physical, err := store.Open(ctx, ref, graphConfig)
		if err != nil {
			return nil, err
		}
		segmentIndexes[i] = physical
	}
	restored, err := index.Restore(ctx, persisted.Metadata.IndexMetadata, segmentIndexes)
	return restored, storagefiles.MapDomainError(err)
}

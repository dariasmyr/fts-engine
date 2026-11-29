package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/generationstore"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func prepareRevision(
	ctx context.Context,
	metadata index.IndexMetadata,
	segmentIndexes []*hnsw.Index,
	pipeline *service.PipelineConfig,
	limits storage.Limits,
) ([]byte, format.FileRef, error) {
	record := ssta.IndexState{IndexMetadata: metadata, Pipeline: pipeline}
	// Check the domain even for a candidate supplied directly to the private
	// write helper. The SSTA codec enforces separate external budgets.
	if err := generationstore.ValidateMetadata(ctx, record); err != nil {
		return nil, format.FileRef{}, err
	}
	if len(segmentIndexes) != len(metadata.Segments) {
		return nil, format.FileRef{}, generationstore.MapDomainError(index.ErrInvalidSegment)
	}
	for i, graph := range segmentIndexes {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, format.FileRef{}, err
		}
		if err := index.ValidateSegmentCompatibility(graph, metadata.Config, len(metadata.Segments[i].Rows)); err != nil {
			return nil, format.FileRef{}, generationstore.MapDomainError(err)
		}
		if err := segment.ValidateLimits(graph, limits); err != nil {
			return nil, format.FileRef{}, err
		}
	}
	return generationstore.EncodeMetadata(record, limits)
}

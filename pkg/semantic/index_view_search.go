package semantic

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// Search validates and prepares raw query embeddings, then searches the
// immutable view.
func (s *IndexView) Search(
	ctx context.Context,
	queries [][]float32,
	k int,
	config QueryConfig,
) (DocumentSearchResult, error) {
	if s == nil {
		return DocumentSearchResult{}, ErrInvalidSegment
	}
	if err := s.validateSearchLimits(ctx, k, config); err != nil {
		return DocumentSearchResult{}, err
	}
	if len(queries) == 0 || len(queries) > s.searchLimits.MaxQueryChunks {
		return DocumentSearchResult{}, ErrInvalidQuery
	}

	values := make([]vector.Value, len(queries))
	for i, query := range queries {
		if err := ctx.Err(); err != nil {
			return DocumentSearchResult{}, err
		}
		value, err := s.spec.Prepare(query)
		if err != nil {
			return DocumentSearchResult{}, err
		}
		values[i] = value
	}

	return s.searchValueQueries(ctx, values, k, config)
}

func (s *IndexView) searchValueQueries(
	ctx context.Context,
	queryVectors []vector.Value,
	k int,
	config QueryConfig,
) (DocumentSearchResult, error) {
	if s.liveCount == 0 {
		return DocumentSearchResult{
			Hits:  []DocumentHit{},
			Stats: hnsw.SearchStats{Termination: hnsw.TerminationComplete},
		}, nil
	}
	candidates, result, err := s.collectChunkCandidates(ctx, queryVectors, config)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	result.Hits, result.DistinctDocuments, err = groupDocumentHits(
		ctx,
		candidates,
		k,
		s.searchLimits.MaxChunksPerResult,
	)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	return result, nil
}

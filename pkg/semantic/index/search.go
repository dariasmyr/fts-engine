package index

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// QueryConfig controls one search. Zero values use index defaults.
type QueryConfig struct {
	// EfSearch is the initial beam width, raised to at least the document count requested.
	EfSearch int
	// VisitLimit is shared by all query vectors, segments and search attempts.
	VisitLimit int
}

// Validate checks request-local query values independently of index ceilings.
func (c QueryConfig) Validate() error {
	query := hnsw.QueryConfig{EfSearch: c.EfSearch, VisitLimit: c.VisitLimit}
	if err := query.Validate(); err != nil {
		return classifiedError{ErrInvalidQueryConfig, err}
	}
	return nil
}

type chunkHit struct {
	Ref      Ref
	Distance float64
}

// DocumentHit identifies a document by its closest matching source chunk.
// BestChunk.DocID is the document ID. Smaller distances are better.
type DocumentHit struct {
	BestChunk Ref
	// BestChunkDistance is the smallest distance found between BestChunk
	// and any query vector.
	BestChunkDistance float64
}

// DocumentSearchResult contains document hits ordered by ascending distance
// and then document ID. For queries encoded into multiple chunks, diagnostics
// are aggregated across all encoded query chunks.
type DocumentSearchResult struct {
	Hits []DocumentHit
	// HNSWSearches is the number of segment-level HNSW searches actually run.
	HNSWSearches int
	// CandidateChunks counts unique (document, chunk) pairs passed to grouping.
	CandidateChunks int
	// DistinctDocuments is counted before Hits is limited to the requested
	// maximum result count.
	DistinctDocuments int
	// GroupingIncomplete reports that the candidate budget did not cover all
	// live chunks or that an underlying ANN search terminated early.
	GroupingIncomplete bool
	// Stats sums traversal work across HNSW searches, including retries.
	// ConfiguredEfSearch is the initial setting; AppliedEfSearch is the peak width.
	Stats hnsw.SearchStats
}

type searchRequest struct {
	k, efSearch, visitLimit    int
	maxCandidates, maxEfSearch int
}

// Search queries the current in-memory committed view. It performs no
// persistence I/O.
func (i Index) Search(
	ctx context.Context,
	queries [][]float32,
	k int,
	config QueryConfig,
) (DocumentSearchResult, error) {
	if ctx == nil {
		return DocumentSearchResult{}, vector.ErrNilContext
	}

	if err := ctx.Err(); err != nil {
		return DocumentSearchResult{}, err
	}
	return i.currentView().Search(ctx, queries, k, config)
}

// ValidateSearchRequest checks request-local search budgets without executing a search.
func (i Index) ValidateSearchRequest(ctx context.Context, k int, config QueryConfig) error {
	if i.state == nil {
		return fmt.Errorf("%w: uninitialized index", ErrInvalidConfig)
	}
	_, err := resolveSearchRequest(ctx, k, config, i.state.config.Operational.Search, i.state.config.Operational.SearchDefaults)
	return err
}

// Search validates and prepares raw query embeddings, then searches the
// immutable view.
func (s *IndexView) Search(
	ctx context.Context,
	queries [][]float32,
	k int,
	config QueryConfig,
) (DocumentSearchResult, error) {
	if s == nil || s.spec.Dimensions() == 0 {
		return DocumentSearchResult{}, fmt.Errorf("%w: uninitialized index view", ErrInvalidConfig)
	}
	request, err := resolveSearchRequest(ctx, k, config, s.searchLimits, s.searchConfig)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	if len(queries) == 0 || len(queries) > s.searchLimits.MaxQueryChunks {
		return DocumentSearchResult{}, fmt.Errorf("%w: count=%d, MaxQueryChunks=%d", ErrInvalidQuery, len(queries), s.searchLimits.MaxQueryChunks)
	}

	values := make([]vector.Vector, len(queries))
	for i, query := range queries {
		if err := ctx.Err(); err != nil {
			return DocumentSearchResult{}, err
		}
		value, err := s.spec.Prepare(query)
		if err != nil {
			cause := fmt.Errorf("query vector %d: %w", i, err)
			return DocumentSearchResult{}, classifiedError{ErrInvalidQuery, cause}
		}
		values[i] = value
	}

	if s.liveCount == 0 {
		return DocumentSearchResult{
			Hits:  []DocumentHit{},
			Stats: hnsw.SearchStats{Termination: hnsw.TerminationComplete},
		}, nil
	}
	candidates, result, err := collectCandidates(ctx, s.segments, s.liveCount, values, request)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	result.Hits, result.DistinctDocuments, err = groupDocumentHits(ctx, candidates, request.k)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	return result, nil
}

func resolveSearchRequest(ctx context.Context, maxResultCount int, config QueryConfig, limits SearchLimits, defaults hnsw.SearchConfig) (searchRequest, error) {
	if ctx == nil {
		return searchRequest{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return searchRequest{}, err
	}
	if err := config.Validate(); err != nil {
		return searchRequest{}, err
	}
	if maxResultCount <= 0 || maxResultCount > limits.MaxResults {
		return searchRequest{}, fmt.Errorf("%w: k=%d, MaxResults=%d", ErrInvalidQueryConfig, maxResultCount, limits.MaxResults)
	}
	configuredEfSearch := resolveEfSearch(config.EfSearch, defaults)
	requiredEfSearch := max(maxResultCount, configuredEfSearch)
	if requiredEfSearch > limits.MaxEfSearch {
		return searchRequest{}, fmt.Errorf(
			"%w: required EfSearch=%d (configured=%d, k=%d), MaxEfSearch=%d",
			ErrInvalidQueryConfig,
			requiredEfSearch,
			configuredEfSearch,
			maxResultCount,
			limits.MaxEfSearch,
		)
	}
	if config.VisitLimit > limits.MaxVisitLimit {
		return searchRequest{}, fmt.Errorf(
			"%w: VisitLimit=%d, MaxVisitLimit=%d",
			ErrInvalidQueryConfig,
			config.VisitLimit,
			limits.MaxVisitLimit,
		)
	}
	visitLimit := config.VisitLimit
	if visitLimit == 0 {
		visitLimit = defaults.VisitLimit
	}
	return searchRequest{
		k: maxResultCount, efSearch: configuredEfSearch, visitLimit: visitLimit,
		maxCandidates: limits.MaxCandidateChunks, maxEfSearch: limits.MaxEfSearch,
	}, nil
}

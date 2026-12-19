package index

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// QueryConfig controls request-local semantic search budgets.
type QueryConfig struct {
	EfSearch        int
	VisitLimit      int
	CandidateChunks int
}

// Validate checks request-local query values independently of index ceilings.
func (c QueryConfig) Validate() error {
	if c.CandidateChunks < 0 {
		return ErrInvalidQueryConfig
	}
	if err := (hnsw.QueryConfig{EfSearch: c.EfSearch, VisitLimit: c.VisitLimit}).Validate(); err != nil {
		return ErrInvalidQueryConfig
	}
	return nil
}

// ChunkHit identifies one matching source chunk and its vector distance from
// the query. Smaller distances are better.
type ChunkHit struct {
	Ref      Ref
	Distance float64
}

// DocumentHit contains the best matching chunks for one document. Distance is
// the smallest chunk distance. Chunks are ordered by ascending distance and
// limited by the configured service limit.
type DocumentHit struct {
	DocID    document.ID
	Distance float64
	Chunks   []ChunkHit
}

// DocumentSearchResult contains document hits ordered by ascending distance
// and then document ID. For queries encoded into multiple chunks, diagnostics
// are aggregated across all encoded query chunks.
type DocumentSearchResult struct {
	Hits []DocumentHit
	// HNSWSearches is the number of segment-level HNSW searches actually run.
	HNSWSearches int
	// CandidateChunks is the total number of chunk candidates considered.
	CandidateChunks int
	// DistinctDocuments is counted before Hits is limited to the requested
	// maximum result count.
	DistinctDocuments int
	// GroupingIncomplete reports that the candidate budget did not cover all
	// live chunks or that an underlying ANN search terminated early.
	GroupingIncomplete bool
	// Stats contains the aggregated vector-search work.
	Stats hnsw.SearchStats
}

type searchRequest struct{ k, efSearch, candidateChunks, visitLimit int }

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
		return ErrInvalidConfig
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
		return DocumentSearchResult{}, ErrInvalidSegment
	}
	request, err := resolveSearchRequest(ctx, k, config, s.searchLimits, s.searchConfig)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	if len(queries) == 0 || len(queries) > s.searchLimits.MaxQueryChunks {
		return DocumentSearchResult{}, ErrInvalidQuery
	}

	values := make([]vector.Vector, len(queries))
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
	result.Hits, result.DistinctDocuments, err = groupDocumentHits(
		ctx,
		candidates,
		request.k,
		s.searchLimits.MaxChunksPerResult,
	)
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
		return searchRequest{}, fmt.Errorf("%w: result count %d, max %d", ErrInvalidQueryConfig, maxResultCount, limits.MaxResults)
	}
	candidateBudget, err := resolveCandidateBudget(config.CandidateChunks, limits.MaxCandidateChunks)
	if err != nil {
		return searchRequest{}, err
	}
	configuredEfSearch := resolveEfSearch(config.EfSearch, defaults)
	requiredEfSearch := max(candidateBudget, configuredEfSearch)
	if requiredEfSearch > limits.MaxEfSearch {
		return searchRequest{}, fmt.Errorf(
			"%w: required ef search %d (configured %d, candidate chunks %d), max %d",
			ErrInvalidQueryConfig,
			requiredEfSearch,
			configuredEfSearch,
			candidateBudget,
			limits.MaxEfSearch,
		)
	}
	if config.VisitLimit > limits.MaxVisitLimit {
		return searchRequest{}, fmt.Errorf(
			"%w: visit limit %d, max %d",
			ErrInvalidQueryConfig,
			config.VisitLimit,
			limits.MaxVisitLimit,
		)
	}
	visitLimit := config.VisitLimit
	if visitLimit == 0 {
		visitLimit = defaults.VisitLimit
	}
	return searchRequest{k: maxResultCount, efSearch: configuredEfSearch, candidateChunks: candidateBudget, visitLimit: visitLimit}, nil
}

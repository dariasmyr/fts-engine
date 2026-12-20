package index

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// QueryConfig controls one search. Zero values use index defaults.
type QueryConfig struct {
	// EfSearch sets the level-zero beam width and the maximum number of chunks
	// retrieved from each segment per query vector.
	EfSearch int
	// VisitLimit is shared by all query vectors and segments.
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
	// GroupingIncomplete reports that the candidates did not cover all
	// live chunks or that an underlying ANN search terminated early.
	GroupingIncomplete bool
	// Stats sums traversal work across HNSW searches. AppliedEfSearch is the
	// largest width used after capping the configured width by segment size.
	Stats hnsw.SearchStats
}

// Search returns up to maxResults unique documents from the current committed view.
// It performs no persistence I/O. The document limit does not widen the beam.
func (i Index) Search(
	ctx context.Context,
	queries [][]float32,
	maxResults int,
	config QueryConfig,
) (DocumentSearchResult, error) {
	if ctx == nil {
		return DocumentSearchResult{}, vector.ErrNilContext
	}

	if err := ctx.Err(); err != nil {
		return DocumentSearchResult{}, err
	}
	return i.currentView().Search(ctx, queries, maxResults, config)
}

// ValidateSearchRequest checks request-local search budgets without executing a search.
func (i Index) ValidateSearchRequest(ctx context.Context, maxResults int, config QueryConfig) error {
	if i.state == nil {
		return fmt.Errorf("%w: uninitialized index", ErrInvalidConfig)
	}
	_, err := resolveSearchRequest(ctx, maxResults, config, i.state.config.Operational.Search, i.state.config.Operational.SearchDefaults)
	return err
}

// Search validates and prepares raw query embeddings, then searches the
// immutable view.
func (s *IndexView) Search(
	ctx context.Context,
	queries [][]float32,
	maxResults int,
	config QueryConfig,
) (DocumentSearchResult, error) {
	if s == nil || s.spec.Dimensions() == 0 {
		return DocumentSearchResult{}, fmt.Errorf("%w: uninitialized index view", ErrInvalidConfig)
	}
	request, err := resolveSearchRequest(ctx, maxResults, config, s.searchLimits, s.searchConfig)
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
	best, result, err := collectCandidates(ctx, s.segments, s.liveCount, values, request)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	result.Hits, err = best.topDocuments(ctx, maxResults)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	return result, nil
}

func resolveSearchRequest(ctx context.Context, maxResults int, config QueryConfig, limits SearchLimits, defaults hnsw.SearchConfig) (QueryConfig, error) {
	if ctx == nil {
		return QueryConfig{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return QueryConfig{}, err
	}
	if err := config.Validate(); err != nil {
		return QueryConfig{}, err
	}
	if maxResults <= 0 {
		return QueryConfig{}, fmt.Errorf("%w: MaxResults=%d must be positive", ErrInvalidQueryConfig, maxResults)
	}
	if config.EfSearch == 0 {
		config.EfSearch = defaults.EfSearch
	}
	if config.EfSearch > limits.MaxEfSearch {
		return QueryConfig{}, fmt.Errorf("%w: EfSearch=%d, MaxEfSearch=%d", ErrInvalidQueryConfig, config.EfSearch, limits.MaxEfSearch)
	}
	if config.VisitLimit == 0 {
		config.VisitLimit = defaults.VisitLimit
	}
	if config.VisitLimit > limits.MaxVisitLimit {
		return QueryConfig{}, fmt.Errorf(
			"%w: VisitLimit=%d, MaxVisitLimit=%d",
			ErrInvalidQueryConfig,
			config.VisitLimit,
			limits.MaxVisitLimit,
		)
	}
	return config, nil
}

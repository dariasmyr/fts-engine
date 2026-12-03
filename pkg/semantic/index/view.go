package index

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// IndexView is one immutable committed semantic index view. It owns neither
// mutable ingest state nor persistence resources, so old views remain usable
// while the index installs newer views.
type IndexView struct {
	segments     []segmentView
	version      IndexVersion
	liveCount    int
	searchLimits SearchLimits
	searchConfig hnsw.SearchConfig
	spec         vector.Spec
}

// DocumentIDs returns each live document in this committed view exactly once.
// The order is unspecified. The returned slice is owned by the caller.
func (v *IndexView) DocumentIDs(ctx context.Context) ([]fts.DocID, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	documentIDs := make([]fts.DocID, 0, v.liveCount)
	for segmentIndex, item := range v.segments {
		if err := contextcheck.PeriodicError(ctx, segmentIndex); err != nil {
			return nil, err
		}
		// A live document version occupies one contiguous VectorID range in one
		// segment, so adjacent live rows are sufficient to suppress its chunks.
		var previous fts.DocID
		for ordinal, row := range item.segment.rows {
			if err := contextcheck.PeriodicError(ctx, ordinal); err != nil {
				return nil, err
			}
			if !item.liveness.Allows(vector.Ordinal(ordinal)) || row.Chunk.DocID == previous {
				continue
			}
			previous = row.Chunk.DocID
			documentIDs = append(documentIDs, previous)
		}
	}
	return documentIDs, nil
}

func newIndexView(
	ctx context.Context,
	version IndexVersion,
	segments []segmentView,
	spec vector.Spec,
	searchLimits SearchLimits,
	search hnsw.SearchConfig,
) (*IndexView, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if spec.Dimensions() <= 0 {
		return nil, ErrInvalidConfig
	}
	view := &IndexView{
		segments:     segments,
		version:      version,
		searchLimits: searchLimits,
		searchConfig: search,
		spec:         spec,
	}
	for i, segment := range view.segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, err
		}
		if segment.segment == nil || segment.liveness.TotalOrdinalCount() != uint32(segment.segment.len()) {
			return nil, ErrInternalState
		}
		view.liveCount += segment.liveness.AllowedOrdinalCount()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return view, nil
}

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
	DocID    fts.DocID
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

func (v *IndexView) validateSearchLimits(ctx context.Context, maxResultCount int, config QueryConfig) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := config.Validate(); err != nil {
		return err
	}
	if maxResultCount <= 0 || maxResultCount > v.searchLimits.MaxResults {
		return fmt.Errorf("%w: result count %d, max %d", ErrInvalidQueryConfig, maxResultCount, v.searchLimits.MaxResults)
	}
	candidateBudget, err := resolveCandidateBudget(config.CandidateChunks, v.searchLimits.MaxCandidateChunks)
	if err != nil {
		return err
	}
	configuredEfSearch := resolveEfSearch(config.EfSearch, v.searchConfig)
	requiredEfSearch := max(candidateBudget, configuredEfSearch)
	if requiredEfSearch > v.searchLimits.MaxEfSearch {
		return fmt.Errorf(
			"%w: required ef search %d (configured %d, candidate chunks %d), max %d",
			ErrInvalidQueryConfig,
			requiredEfSearch,
			configuredEfSearch,
			candidateBudget,
			v.searchLimits.MaxEfSearch,
		)
	}
	if config.VisitLimit > v.searchLimits.MaxVisitLimit {
		return fmt.Errorf(
			"%w: visit limit %d, max %d",
			ErrInvalidQueryConfig,
			config.VisitLimit,
			v.searchLimits.MaxVisitLimit,
		)
	}
	return nil
}

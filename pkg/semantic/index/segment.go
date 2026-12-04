package index

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

// segment searches one immutable HNSW segment. The HNSW index retains the
// authoritative vector store; rows map its local ordinals to semantic identities.
type segment struct {
	id    SegmentID
	rows  []VectorRow
	index *hnsw.Index
}

// buildSegment builds the target immutable semantic segment. The HNSW index
// navigates source rows by local ordinal; rows resolve those ordinals to stable
// semantic identities.
func buildSegment(
	ctx context.Context,
	id SegmentID,
	spec vector.Spec,
	source *store.Dense,
	rows []VectorRow,
	config hnsw.Config,
) (*segment, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if id == 0 || spec.Dimensions() <= 0 {
		return nil, ErrInvalidSegment
	}

	index, err := hnsw.Build(ctx, source, config)
	if err != nil {
		return nil, err
	}

	vectors := index.Vectors()
	if vectors == nil || len(rows) != vectors.Len() || index.Len() != vectors.Len() || vectors.Spec() != spec {
		return nil, ErrInvalidSegment
	}
	return &segment{
		id:    id,
		rows:  rows,
		index: index,
	}, nil
}

func (s *segment) rowAt(index int) (VectorRow, bool) {
	if s == nil || index < 0 || index >= len(s.rows) {
		return VectorRow{}, false
	}
	return s.rows[index], true
}

func (s *segment) searchValue(ctx context.Context, query vector.Value, k int, options hnsw.QueryConfig) (hnsw.SearchResult, error) {
	if s == nil || s.index == nil {
		return hnsw.SearchResult{}, ErrInvalidSegment
	}
	return s.index.SearchValue(ctx, query, k, options)
}

func (s *segment) len() int {
	if s == nil || s.index == nil {
		return 0
	}
	return s.index.Len()
}

// ValidateSegmentCompatibility checks the relationship between a physical
// index and its semantic configuration and row count, without traversing either.
func ValidateSegmentCompatibility(index *hnsw.Index, config Config, rowCount int) error {
	spec, err := vector.NewSpec(config.Dimensions, config.Metric)
	if err != nil {
		return ErrInvalidConfig
	}
	return validateSegmentCompatibility(index, spec, config.Build, rowCount)
}

func validateSegmentCompatibility(index *hnsw.Index, spec vector.Spec, build hnsw.BuildConfig, rowCount int) error {
	vectors := index.Vectors()
	if vectors == nil || vectors.Len() != rowCount || index.Len() != rowCount || vectors.Spec() != spec {
		return ErrInvalidSegment
	}
	info := index.BuildInfo()
	if info.MaxNeighbors != build.MaxNeighbors || info.EfConstruction != build.EfConstruction || info.Seed != build.Seed {
		return ErrInvalidSegment
	}
	return nil
}

const defaultCandidateChunks = 20

// segmentView binds an immutable physical segment to an immutable local
// liveness filter. The filter is view state, not mutable segment state.
type segmentView struct {
	segment  *segment
	liveness ordinalset.Set
}

type chunkSearchResult struct {
	Hits       []ChunkHit
	Stats      hnsw.SearchStats
	Incomplete bool
}

func mergeSearchStats(total *hnsw.SearchStats, partial hnsw.SearchStats) {
	total.ConfiguredEfSearch = max(total.ConfiguredEfSearch, partial.ConfiguredEfSearch)
	total.AppliedEfSearch = max(total.AppliedEfSearch, partial.AppliedEfSearch)
	total.VisitedNodes += partial.VisitedNodes
	total.ExpandedNodes += partial.ExpandedNodes
	total.DistanceComputations += partial.DistanceComputations
	total.RejectedNodes += partial.RejectedNodes
	if partial.Termination == hnsw.TerminationVisitLimit || total.Termination == hnsw.TerminationVisitLimit {
		total.Termination = hnsw.TerminationVisitLimit
	} else if total.Termination == "" {
		total.Termination = partial.Termination
	}
}

func resolveCandidateBudget(candidateChunks, maxCandidates int) (int, error) {
	if candidateChunks == 0 {
		return min(defaultCandidateChunks, maxCandidates), nil
	}
	if candidateChunks < 0 || candidateChunks > maxCandidates {
		return 0, fmt.Errorf("%w: candidate chunks %d, max %d", ErrInvalidQueryConfig, candidateChunks, maxCandidates)
	}
	return candidateChunks, nil
}

func resolveEfSearch(efSearch int, defaults hnsw.SearchConfig) int {
	if efSearch == 0 {
		return defaults.EfSearch
	}
	return efSearch
}

func searchSegmentChunksValue(ctx context.Context, spec vector.Spec, view segmentView, query vector.Value, k int, searchOptions hnsw.QueryConfig) (chunkSearchResult, error) {
	if k <= 0 {
		return chunkSearchResult{}, fmt.Errorf("%w: k must be positive: got %d", ErrInvalidQueryConfig, k)
	}
	if ctx == nil {
		return chunkSearchResult{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return chunkSearchResult{}, err
	}
	if err := spec.ValidateValue(query); err != nil {
		return chunkSearchResult{}, err
	}
	if view.liveness.AllowedOrdinalCount() == 0 {
		return chunkSearchResult{Hits: []ChunkHit{}}, nil
	}
	searchOptions.ResultFilter = view.liveness
	result, err := view.segment.searchValue(ctx, query, k, searchOptions)
	if err != nil {
		return chunkSearchResult{}, err
	}
	hits := make([]ChunkHit, len(result.Hits))
	for i, hit := range result.Hits {
		row, ok := view.segment.rowAt(int(hit.Ordinal))
		if !ok {
			return chunkSearchResult{}, ErrInternalState
		}
		hits[i] = ChunkHit{Ref: row.Chunk, Distance: hit.Distance}
	}
	return chunkSearchResult{Hits: hits, Stats: result.Stats, Incomplete: result.Incomplete}, nil
}

func compareChunkHits(a, b ChunkHit) int {
	if a.Distance < b.Distance {
		return -1
	}
	if a.Distance > b.Distance {
		return 1
	}
	if a.Ref.ID < b.Ref.ID {
		return -1
	}
	if a.Ref.ID > b.Ref.ID {
		return 1
	}
	return 0
}

func compareDocumentHits(a, b DocumentHit) int {
	if a.Distance < b.Distance {
		return -1
	}
	if a.Distance > b.Distance {
		return 1
	}
	if a.DocID < b.DocID {
		return -1
	}
	if a.DocID > b.DocID {
		return 1
	}
	return 0
}

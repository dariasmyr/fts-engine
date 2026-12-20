package index

import (
	"cmp"
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// segment binds the search graph to semantic rows in the same ordinal order.
type segment struct {
	id    SegmentID
	rows  []vectorRow
	index *hnsw.Index
}

// buildSegment builds the target immutable semantic segment. The HNSW index
// navigates source rows by local ordinal; rows resolve those ordinals to stable
// semantic identities.
func buildSegment(
	ctx context.Context,
	id SegmentID,
	spec vector.Spec,
	source vector.Matrix,
	rows []vectorRow,
	config hnsw.Config,
) (*segment, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if id == 0 || spec.Dimensions() <= 0 {
		return nil, fmt.Errorf("%w: ID=%d, Dimensions=%d (min 1)", ErrInvalidSegment, id, spec.Dimensions())
	}

	index, err := hnsw.Build(ctx, source, config)
	if err != nil {
		return nil, fmt.Errorf("build segment %d: %w", id, err)
	}

	vectors := index.Vectors()
	if vectors == nil || len(rows) != vectors.Len() || index.Len() != vectors.Len() || vectors.Spec() != spec {
		return nil, fmt.Errorf("%w: segment %d, rows=%d, nodes=%d, expected dimensions=%d", ErrInvalidSegment, id, len(rows), index.Len(), spec.Dimensions())
	}
	return &segment{
		id:    id,
		rows:  rows,
		index: index,
	}, nil
}

func (s *segment) rowAt(index int) (vectorRow, bool) {
	if s == nil || index < 0 || index >= len(s.rows) {
		return vectorRow{}, false
	}
	return s.rows[index], true
}

func (s *segment) len() int {
	if s == nil || s.index == nil {
		return 0
	}
	return s.index.Len()
}

// validateSegmentCompatibility checks the relationship between a physical
// index and its semantic configuration and row count, without traversing either.
func validateSegmentCompatibility(index *hnsw.Index, config Config, rowCount int) error {
	spec, err := vector.NewSpec(config.Dimensions)
	if err != nil {
		return classifiedError{ErrInvalidConfig, err}
	}
	if index == nil {
		return fmt.Errorf("%w: missing HNSW index", ErrInvalidSegment)
	}
	vectors := index.Vectors()
	switch m := vectors.(type) {
	case *vector.Float32Matrix:
		if m == nil || config.Representation != vector.Float32 {
			return fmt.Errorf("%w: incompatible Float32 matrix", ErrInvalidSegment)
		}
	case *vector.Int8Matrix:
		if m == nil || config.Representation != vector.Int8 {
			return fmt.Errorf("%w: incompatible Int8 matrix", ErrInvalidSegment)
		}
	default:
		return fmt.Errorf("%w: unexpected vector matrix %T", ErrInvalidSegment, vectors)
	}
	if vectors.Len() != rowCount || index.Len() != rowCount {
		return fmt.Errorf("%w: %d rows, %d vectors, %d graph nodes", ErrInvalidSegment, rowCount, vectors.Len(), index.Len())
	}
	if vectors.Spec() != spec {
		return fmt.Errorf("%w: vector dimensions %d, expected %d", ErrInvalidSegment, vectors.Spec().Dimensions(), config.Dimensions)
	}
	info := index.BuildInfo()
	if info.MaxNeighbors != config.Build.MaxNeighbors || info.EfConstruction != config.Build.EfConstruction || info.Seed != config.Build.Seed {
		return fmt.Errorf("%w: HNSW build settings differ from index configuration", ErrInvalidSegment)
	}
	return nil
}

// segmentView binds an immutable physical segment to an immutable local
// liveness filter. The filter is view state, not mutable segment state.
type segmentView struct {
	segment  *segment
	liveness ordinalset.Set
}

type chunkSearchResult struct {
	Hits       []chunkHit
	Stats      hnsw.SearchStats
	Incomplete bool
}

func mergeSearchStats(total *hnsw.SearchStats, partial hnsw.SearchStats) {
	total.ConfiguredEfSearch = max(total.ConfiguredEfSearch, partial.ConfiguredEfSearch)
	total.AppliedEfSearch = max(total.AppliedEfSearch, partial.AppliedEfSearch)
	total.VisitedNodes += partial.VisitedNodes
	total.ExpandedNodes += partial.ExpandedNodes
	total.UpperExpandedNodes += partial.UpperExpandedNodes
	total.Level0ExpandedNodes += partial.Level0ExpandedNodes
	total.DistanceComputations += partial.DistanceComputations
	total.RejectedNodes += partial.RejectedNodes
	if partial.Termination == hnsw.TerminationVisitLimit || total.Termination == hnsw.TerminationVisitLimit {
		total.Termination = hnsw.TerminationVisitLimit
	} else if total.Termination == "" {
		total.Termination = partial.Termination
	}
}

func resolveEfSearch(efSearch int, defaults hnsw.SearchConfig) int {
	if efSearch == 0 {
		return defaults.EfSearch
	}
	return efSearch
}

func (view segmentView) search(ctx context.Context, query vector.Vector, k int, searchOptions hnsw.QueryConfig) (chunkSearchResult, error) {
	if k <= 0 {
		return chunkSearchResult{}, fmt.Errorf("%w: k must be positive: got %d", ErrInvalidQueryConfig, k)
	}
	if ctx == nil {
		return chunkSearchResult{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return chunkSearchResult{}, err
	}
	if view.segment == nil || view.segment.index == nil {
		return chunkSearchResult{}, fmt.Errorf("%w: missing segment or HNSW index", ErrInvalidSegment)
	}
	if view.liveness.AllowedOrdinalCount() == 0 {
		return chunkSearchResult{Hits: []chunkHit{}}, nil
	}
	searchOptions.ResultFilter = view.liveness
	result, err := view.segment.index.SearchVector(ctx, query, k, searchOptions)
	if err != nil {
		return chunkSearchResult{}, err
	}
	hits := make([]chunkHit, len(result.Hits))
	for i, hit := range result.Hits {
		row, ok := view.segment.rowAt(int(hit.Ordinal))
		if !ok {
			return chunkSearchResult{}, fmt.Errorf("%w: ordinal=%d, rows=%d", ErrInternalState, hit.Ordinal, len(view.segment.rows))
		}
		hits[i] = chunkHit{Ref: row.Chunk, Distance: hit.Distance}
	}
	return chunkSearchResult{Hits: hits, Stats: result.Stats, Incomplete: result.Incomplete}, nil
}

func compareChunkHits(a, b chunkHit) int {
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
	return cmp.Compare(a.Ref.DocID, b.Ref.DocID)
}

func compareDocumentHits(a, b DocumentHit) int {
	if a.BestChunkDistance < b.BestChunkDistance {
		return -1
	}
	if a.BestChunkDistance > b.BestChunkDistance {
		return 1
	}
	return cmp.Compare(a.BestChunk.DocID, b.BestChunk.DocID)
}

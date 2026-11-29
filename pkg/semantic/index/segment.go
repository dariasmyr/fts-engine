package index

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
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
	source *matrix.Matrix,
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

	vectors := index.Matrix()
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
	matrix := index.Matrix()
	if matrix == nil || matrix.Len() != rowCount || index.Len() != rowCount || matrix.Spec() != spec {
		return ErrInvalidSegment
	}
	info := index.BuildInfo()
	if info.MaxNeighbors != build.MaxNeighbors || info.EfConstruction != build.EfConstruction || info.Seed != build.Seed {
		return ErrInvalidSegment
	}
	return nil
}

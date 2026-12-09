package hnsw

import (
	"context"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

// Build constructs an immutable HNSW index over vector rows in stable ordinal
// order 0..vectors.Len()-1. The index retains vectors for searching.
func Build(
	ctx context.Context,
	vectors *store.Dense,
	config Config,
) (*Index, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if vectors == nil {
		return nil, ErrInvalidSource
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}

	spec := vectors.Spec()
	if spec.Dimensions() <= 0 {
		return nil, ErrInvalidSource
	}

	vectorCount := vectors.Len()
	if uint64(vectorCount) >= math.MaxUint32 {
		return nil, ErrInvalidSource
	}
	components, ok := checkedMultiply(uint64(vectorCount), uint64(spec.Dimensions()))
	if !ok || components > uint64(math.MaxInt) {
		return nil, ErrInvalidSource
	}

	buildState := newBuildState(config.Build, spec, vectors, vectorCount)

	for row := range vectorCount {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := buildState.addNextNode(ctx); err != nil {
			return nil, fmt.Errorf("vector/hnsw: add vector row %d: %w", row, err)
		}
	}

	return buildState.finish(ctx, config)
}

func checkedMultiply(a, b uint64) (uint64, bool) {
	if a != 0 && b > math.MaxUint64/a {
		return 0, false
	}
	return a * b, true
}

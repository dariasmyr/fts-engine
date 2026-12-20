package hnsw

import (
	"context"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Build constructs an immutable HNSW index over vector rows in stable ordinal
// order 0..vectors.Len()-1. The index retains vectors for searching.
func Build(
	ctx context.Context,
	vectors vector.Matrix,
	config Config,
) (*Index, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if vectors == nil {
		return nil, fmt.Errorf("%w: nil matrix", ErrInvalidSource)
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}

	spec := vectors.Spec()
	if spec.Dimensions() <= 0 {
		return nil, fmt.Errorf("%w: Dimensions=%d (min 1)", ErrInvalidSource, spec.Dimensions())
	}

	vectorCount := vectors.Len()
	if uint64(vectorCount) >= math.MaxUint32 || vectorCount > math.MaxInt/spec.Dimensions() {
		return nil, fmt.Errorf("%w: rows=%d, Dimensions=%d", ErrInvalidSource, vectorCount, spec.Dimensions())
	}

	buildState := newBuildState(config.Build, vectors)

	for row := range vectorCount {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := buildState.addNextNode(ctx); err != nil {
			return nil, fmt.Errorf("add row %d: %w", row, err)
		}
	}

	return buildState.finish(ctx, config)
}

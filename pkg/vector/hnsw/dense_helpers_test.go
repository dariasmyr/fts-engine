package hnsw

import (
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

func newCanonicalTestDense(dimensions int, metric vector.Metric, values []float32) (*store.Dense, error) {
	if dimensions <= 0 || len(values)%dimensions != 0 {
		return nil, vector.ErrDimensionMismatch
	}
	mutable, err := store.NewMutable(dimensions, metric, len(values)/dimensions)
	if err != nil {
		return nil, err
	}
	for row := range len(values) / dimensions {
		start := row * dimensions
		if err := mutable.AppendCanonical(values[start : start+dimensions]); err != nil {
			return nil, fmt.Errorf("row %d: %w", row, err)
		}
	}
	return mutable.Seal()
}

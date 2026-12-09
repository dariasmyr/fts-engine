package hnsw

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

func newCanonicalTestDense(dimensions int, metric vector.Metric, values []float32) (*store.Dense, error) {
	if dimensions <= 0 || len(values)%dimensions != 0 {
		return nil, vector.ErrDimensionMismatch
	}
	rows := make([][]float32, len(values)/dimensions)
	for row := range rows {
		start := row * dimensions
		rows[row] = values[start : start+dimensions]
	}
	return store.New(dimensions, metric, rows)
}

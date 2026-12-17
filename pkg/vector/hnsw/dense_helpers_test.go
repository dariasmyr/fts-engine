package hnsw

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func newCanonicalTestDense(spec vector.Spec, values []float32) (*vector.Float32Matrix, error) {
	dimensions := spec.Dimensions()
	if dimensions <= 0 || len(values)%dimensions != 0 {
		return nil, vector.ErrDimensionMismatch
	}
	rows := make([][]float32, len(values)/dimensions)
	for row := range rows {
		start := row * dimensions
		rows[row] = values[start : start+dimensions]
	}
	return vector.NewFloat32Matrix(spec, rows)
}

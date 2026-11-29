package matrix

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/dense"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/dot"
)

// Matrix is an immutable contiguous in-memory matrix of canonical vector values.
// Rows are addressed by Ordinal. Matrix owns its storage and is safe for
// concurrent reads.
type Matrix struct {
	spec   vector.Spec
	values []float32
}

// NewMatrix validates, prepares, and copies vectors into contiguous memory.
func NewMatrix(dimensions int, metric vector.Metric, vectors [][]float32) (*Matrix, error) {
	builder, err := NewMatrixBuilder(dimensions, metric, len(vectors))
	if err != nil {
		return nil, err
	}
	for row, value := range vectors {
		if err := builder.Add(value); err != nil {
			return nil, fmt.Errorf("vector: prepare row %d: %w", row, err)
		}
	}
	return builder.Build()
}

func newMatrix(spec vector.Spec, values []float32) *Matrix {
	return &Matrix{spec: spec, values: values}
}

// Len returns the number of rows.
func (m *Matrix) Len() int {
	if m == nil || m.spec.Dimensions() <= 0 {
		return 0
	}
	return len(m.values) / m.spec.Dimensions()
}

// Spec returns the immutable definition shared by all matrix rows.
func (m *Matrix) Spec() vector.Spec {
	if m == nil {
		return vector.Spec{}
	}
	return m.spec
}

// ReadInto copies one row into dst without exposing matrix storage.
func (m *Matrix) ReadInto(ctx context.Context, ordinal vector.Ordinal, dst []float32) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if m == nil || m.spec.Dimensions() <= 0 {
		return vector.ErrInvalidDimensions
	}
	if len(dst) != m.spec.Dimensions() {
		return fmt.Errorf("%w: got %d, want %d", vector.ErrDimensionMismatch, len(dst), m.spec.Dimensions())
	}
	row, err := m.row(ordinal)
	if err != nil {
		return err
	}
	copy(dst, row)
	return nil
}

// Distance returns the distance from a query value to one row.
func (m *Matrix) Distance(query vector.Value, ordinal vector.Ordinal) (float64, error) {
	if m == nil || m.spec.ValidateValue(query) != nil {
		return 0, vector.ErrDimensionMismatch
	}
	row, err := m.row(ordinal)
	if err != nil {
		return 0, err
	}
	return m.distanceValues(components(query), row), nil
}

// DistanceBatch returns distances from a query value to a batch of
// up to four matrix rows. Only the first count ordinals are read; remaining
// results are zero.
func (m *Matrix) DistanceBatch(query vector.Value, ordinals [4]vector.Ordinal, count int) ([4]float64, error) {
	if m == nil || m.spec.ValidateValue(query) != nil {
		return [4]float64{}, vector.ErrDimensionMismatch
	}
	if err := validateBatchCount(count); err != nil {
		return [4]float64{}, err
	}
	return m.distanceValuesBatch(components(query), ordinals, count)
}

// DistanceRows returns the distance between two rows.
func (m *Matrix) DistanceRows(a, b vector.Ordinal) (float64, error) {
	if m == nil {
		return 0, vector.ErrInvalidDimensions
	}
	left, err := m.row(a)
	if err != nil {
		return 0, err
	}
	right, err := m.row(b)
	if err != nil {
		return 0, err
	}
	return m.distanceValues(left, right), nil
}

func (m *Matrix) distanceValues(a, b []float32) float64 {
	switch m.spec.Metric() {
	case vector.MetricCosine:
		return dense.CosineDistance(a, b)
	case vector.MetricL2Squared:
		return dense.L2Squared(a, b)
	default:
		panic("vector: distanceValues called with an invalid Spec")
	}
}

func components(value vector.Value) []float32 {
	return dense.Value[vector.Metric, vector.Normalization](value).Components()
}

// DistanceRowsBatch returns distances from one row to a batch of up to four
// other rows. It selects scalar, batch x2, or batch x4 computation according
// to count. Only the first count ordinals are read; remaining results are zero.
// P.S. Inspired by Faiss method qdis.distances_batch_4().
func (m *Matrix) DistanceRowsBatch(a vector.Ordinal, bs [4]vector.Ordinal, count int) ([4]float64, error) {
	if m == nil {
		return [4]float64{}, vector.ErrInvalidDimensions
	}
	if err := validateBatchCount(count); err != nil {
		return [4]float64{}, err
	}
	target, err := m.row(a)
	if err != nil {
		return [4]float64{}, err
	}
	return m.distanceValuesBatch(target, bs, count)
}

func (m *Matrix) distanceValuesBatch(target []float32, ordinals [4]vector.Ordinal, count int) ([4]float64, error) {
	var rows [4][]float32
	for i := range count {
		row, err := m.row(ordinals[i])
		if err != nil {
			return [4]float64{}, err
		}
		rows[i] = row
	}
	if m.spec.Metric() != vector.MetricCosine {
		// batch dot products currently target only the cosine build hot path. Other
		// metrics retain their existing scalar distance implementation.
		var result [4]float64
		for i := range count {
			result[i] = m.distanceValues(target, rows[i])
		}
		return result, nil
	}

	var similarities [4]float64
	// select the implementation for the actual number of rows, avoiding
	// unused dot products for an incomplete batch.
	switch count {
	case 1:
		similarities[0] = dot.Float64(target, rows[0])
	case 2:
		similarities[0], similarities[1] = dot.Batch2(target, rows[0], rows[1])
	case 3:
		similarities[0], similarities[1] = dot.Batch2(target, rows[0], rows[1])
		similarities[2] = dot.Float64(target, rows[2])
	case 4:
		similarities = dot.Batch4(target, rows[0], rows[1], rows[2], rows[3])
	}
	var result [4]float64
	for i := range count {
		result[i] = dense.CosineDistanceFromDot(similarities[i])
	}
	return result, nil
}

func (m *Matrix) row(ordinal vector.Ordinal) ([]float32, error) {
	if uint64(ordinal) >= uint64(m.Len()) {
		return nil, fmt.Errorf("%w: %d", vector.ErrOrdinalOutOfRange, ordinal)
	}
	dimensions := m.spec.Dimensions()
	start := int(ordinal) * dimensions
	return m.values[start : start+dimensions], nil
}

func validateBatchCount(count int) error {
	if count < 1 || count > 4 {
		return fmt.Errorf("vector: invalid batch count: %d", count)
	}
	return nil
}

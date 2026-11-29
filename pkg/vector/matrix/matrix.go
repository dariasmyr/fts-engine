package matrix

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/dense"
)

// Matrix is an immutable contiguous in-memory matrix of canonical vector values.
// Rows are addressed by Ordinal. Matrix owns its storage and is safe for
// concurrent reads. A Matrix must not be copied after first use.
type Matrix struct {
	spec        vector.Spec
	values      []float32
	decodedFile format.FileRef
	encodedFile atomic.Pointer[format.FileRef]
}

// New validates, prepares, and copies vectors into contiguous memory.
func New(dimensions int, metric vector.Metric, vectors [][]float32) (*Matrix, error) {
	builder, err := NewBuilder(dimensions, metric, len(vectors))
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
	return dense.Distance(dense.Metric(m.spec.Metric()), components(query), row), nil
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
	return dense.Distance(dense.Metric(m.spec.Metric()), left, right), nil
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
	dimensions, size := m.spec.Dimensions(), uint64(m.Len())
	for i := range count {
		ordinal := ordinals[i]
		if uint64(ordinal) >= size {
			return [4]float64{}, ordinalOutOfRange(ordinal)
		}
		start := int(ordinal) * dimensions
		rows[i] = m.values[start : start+dimensions]
	}
	var result [4]float64
	dense.DistanceBatch(dense.Metric(m.spec.Metric()), target, &rows, count, &result)
	return result, nil
}

func (m *Matrix) row(ordinal vector.Ordinal) ([]float32, error) {
	if uint64(ordinal) >= uint64(m.Len()) {
		return nil, ordinalOutOfRange(ordinal)
	}
	dimensions := m.spec.Dimensions()
	start := int(ordinal) * dimensions
	return m.values[start : start+dimensions], nil
}

func ordinalOutOfRange(ordinal vector.Ordinal) error {
	return fmt.Errorf("%w: %d", vector.ErrOrdinalOutOfRange, ordinal)
}

func validateBatchCount(count int) error {
	if count < 1 || count > 4 {
		return fmt.Errorf("vector: invalid batch count: %d", count)
	}
	return nil
}

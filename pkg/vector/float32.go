package vector

import (
	"context"
	"fmt"
	"iter"
	"math"
	"weak"
)

// Float32Matrix is an immutable contiguous in-memory matrix of canonical vector values.
// Rows are addressed by Ordinal. Float32Matrix owns its storage and is safe for
// concurrent reads.
// For example, vectors [1, 0] and [0, 1] are stored as [1, 0, 0, 1];
// ordinal 1 selects the second vector, [0, 1].
type Float32Matrix struct {
	spec   Spec
	values []float32
}

// Identity is a comparable, process-local identity for immutable row storage.
// It neither exposes nor keeps the backing array alive.
type Identity struct{ rows weak.Pointer[float32] }

// Identity lets persistence recognize the same exact rows without comparing their contents.
func (m *Float32Matrix) Identity() Identity {
	if m == nil || len(m.values) == 0 {
		return Identity{}
	}
	return Identity{weak.Make(&m.values[0])}
}

// NewFloat32Matrix prepares each input row directly in its final storage.
func NewFloat32Matrix(spec Spec, vectors [][]float32) (*Float32Matrix, error) {
	m, err := newFloat32Matrix(spec, len(vectors))
	if err != nil {
		return nil, err
	}
	for row, value := range vectors {
		if _, err := spec.PrepareInto(m.rowAt(Ordinal(row)), value); err != nil {
			return nil, fmt.Errorf("row %d: %w", row, err)
		}
	}
	return m, nil
}

// NewFloat32MatrixFromVectors copies exactly count prepared rows into their
// final storage without renormalizing them. Each value may be reused after
// yield returns. A source error discards the incomplete matrix.
func NewFloat32MatrixFromVectors(spec Spec, count int, rows iter.Seq2[Vector, error]) (*Float32Matrix, error) {
	if rows == nil {
		return nil, fmt.Errorf("vector: nil row sequence")
	}
	m, err := newFloat32Matrix(spec, count)
	if err != nil {
		return nil, err
	}
	err = consumeVectors(spec, count, rows, func(i int, value Vector) {
		copy(m.rowAt(Ordinal(i)), value.components)
	})
	if err != nil {
		return nil, err
	}
	return m, nil
}

func newFloat32Matrix(spec Spec, count int) (*Float32Matrix, error) {
	d := spec.Dimensions()
	if d <= 0 {
		return nil, fmt.Errorf("%w: uninitialized spec", ErrInvalidDimensions)
	}
	if uint64(count) > math.MaxUint32 || count > math.MaxInt/d {
		return nil, fmt.Errorf("%w: invalid matrix size, rows=%d, Dimensions=%d", ErrDimensionMismatch, count, d)
	}
	values := make([]float32, count*d)
	return &Float32Matrix{spec: spec, values: values}, nil
}

// Len returns the number of rows.
func (m *Float32Matrix) Len() int {
	if m == nil || m.spec.Dimensions() <= 0 {
		return 0
	}
	return len(m.values) / m.spec.Dimensions()
}

// VectorBytes reports the size of the stored components.
func (m *Float32Matrix) VectorBytes() uint64 { return uint64(len(m.values)) * 4 }

// Spec returns the immutable definition shared by all matrix rows.
func (m *Float32Matrix) Spec() Spec {
	if m == nil {
		return Spec{}
	}
	return m.spec
}

// Row returns a prepared value backed by the immutable matrix without copying.
func (m *Float32Matrix) Row(ordinal Ordinal) (Vector, error) {
	row, err := m.row(ordinal)
	return Vector{components: row}, err
}

// ReadInto copies one row into dst without exposing matrix storage.
func (m *Float32Matrix) ReadInto(ctx context.Context, ordinal Ordinal, dst []float32) error {
	if ctx == nil {
		return ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if m == nil || m.spec.Dimensions() <= 0 {
		return ErrInvalidDimensions
	}
	if len(dst) != m.spec.Dimensions() {
		return fmt.Errorf("%w: got %d, want %d", ErrDimensionMismatch, len(dst), m.spec.Dimensions())
	}
	row, err := m.row(ordinal)
	if err != nil {
		return err
	}
	copy(dst, row)
	return nil
}

// DistanceQuery scores a prepared query against up to four rows.
func (m *Float32Matrix) DistanceQuery(q *Query, ordinals [4]Ordinal, count int) ([4]float64, error) {
	query := q.Vector()
	if err := m.Spec().ValidateVector(query); err != nil {
		return [4]float64{}, err
	}
	if err := validateBatchCount(count); err != nil {
		return [4]float64{}, err
	}
	return m.distanceBatch(query.components, ordinals, count)
}

// DistanceRows returns distances from one row to a batch of up to four
// other rows. It selects scalar, batch x2, or batch x4 computation according
// to count. Only the first count ordinals are read; remaining results are zero.
func (m *Float32Matrix) DistanceRows(a Ordinal, bs [4]Ordinal, count int) ([4]float64, error) {
	if m == nil {
		return [4]float64{}, ErrInvalidDimensions
	}
	if err := validateBatchCount(count); err != nil {
		return [4]float64{}, err
	}
	target, err := m.row(a)
	if err != nil {
		return [4]float64{}, err
	}
	return m.distanceBatch(target, bs, count)
}

func (m *Float32Matrix) distanceBatch(target []float32, ordinals [4]Ordinal, count int) ([4]float64, error) {
	if count == 1 {
		row, err := m.row(ordinals[0])
		if err != nil {
			return [4]float64{}, err
		}
		return float32Distances(target, row), nil
	}
	var rows [4][]float32
	// Len divides by the dimension count. Resolve it once for the whole batch.
	size := uint64(m.Len())
	for i := range count {
		ordinal := ordinals[i]
		if uint64(ordinal) >= size {
			return [4]float64{}, fmt.Errorf("%w: ordinal=%d, rows=%d", ErrOrdinalOutOfRange, ordinal, size)
		}
		rows[i] = m.rowAt(ordinal)
	}
	return float32Distances(target, rows[:count]...), nil
}

func (m *Float32Matrix) row(ordinal Ordinal) ([]float32, error) {
	if uint64(ordinal) >= uint64(m.Len()) {
		return nil, fmt.Errorf("%w: ordinal=%d, rows=%d", ErrOrdinalOutOfRange, ordinal, m.Len())
	}
	return m.rowAt(ordinal), nil
}

// rowAt borrows a row after the caller has checked its ordinal.
func (m *Float32Matrix) rowAt(ordinal Ordinal) []float32 {
	dimensions := m.spec.Dimensions()
	start := int(ordinal) * dimensions
	return m.values[start : start+dimensions]
}

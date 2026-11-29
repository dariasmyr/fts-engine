package matrix

import (
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

var ErrMatrixBuilderFinalized = errors.New("vector: matrix builder is finalized")

// MatrixBuilder incrementally constructs one immutable Matrix. It owns its
// backing storage and validates raw or canonical input at the boundary where it
// enters the builder. Build transfers that storage without rescanning it.
type MatrixBuilder struct {
	spec      vector.Spec
	values    []float32
	finalized bool
}

// NewMatrixBuilder creates an empty builder with capacity for rowCapacity rows.
func NewMatrixBuilder(dimensions int, metric vector.Metric, rowCapacity int) (*MatrixBuilder, error) {
	spec, err := vector.NewSpec(dimensions, metric)
	if err != nil {
		return nil, err
	}
	if rowCapacity < 0 || rowCapacity > math.MaxInt/dimensions {
		return nil, vector.ErrDimensionMismatch
	}
	return &MatrixBuilder{
		spec:   spec,
		values: make([]float32, 0, rowCapacity*dimensions),
	}, nil
}

// Add validates, prepares, and appends one raw vector.
func (b *MatrixBuilder) Add(value []float32) error {
	if err := b.ready(); err != nil {
		return err
	}
	row := b.appendRow()
	if _, err := b.spec.PrepareInto(row, value); err != nil {
		b.values = b.values[:len(b.values)-b.spec.Dimensions()]
		return err
	}
	return nil
}

// AddCanonical validates and appends one canonical stored vector. It is for
// untrusted imported representations that claim to already be canonical.
func (b *MatrixBuilder) AddCanonical(value []float32) error {
	if err := b.ready(); err != nil {
		return err
	}
	row := b.appendRow()
	if err := copyCanonical(b.spec, row, value); err != nil {
		b.values = b.values[:len(b.values)-b.spec.Dimensions()]
		return err
	}
	return nil
}

// AddValue appends a vector previously produced for the same vector spec.
// Compatibility is checked from opaque provenance without rescanning components.
func (b *MatrixBuilder) AddValue(value vector.Value) error {
	if err := b.ready(); err != nil {
		return err
	}
	if err := b.spec.ValidateValue(value); err != nil {
		return err
	}
	copy(b.appendRow(), components(value))
	return nil
}

// AddRow copies one trusted row from an immutable compatible Matrix
// without rescanning its components.
func (b *MatrixBuilder) AddRow(matrix *Matrix, ordinal vector.Ordinal) error {
	if err := b.ready(); err != nil {
		return err
	}
	if matrix == nil || matrix.spec != b.spec {
		return vector.ErrDimensionMismatch
	}
	row, err := matrix.row(ordinal)
	if err != nil {
		return err
	}
	copy(b.appendRow(), row)
	return nil
}

// Len returns the number of appended rows.
func (b *MatrixBuilder) Len() int {
	if b == nil || b.spec.Dimensions() <= 0 {
		return 0
	}
	return len(b.values) / b.spec.Dimensions()
}

// Build finalizes the builder and transfers its backing storage to a Matrix.
// Calls after a successful Build return ErrMatrixBuilderFinalized.
func (b *MatrixBuilder) Build() (*Matrix, error) {
	if err := b.ready(); err != nil {
		return nil, err
	}
	values := b.values[:len(b.values):len(b.values)]
	matrix := newMatrix(b.spec, values)
	b.values = nil
	b.finalized = true
	return matrix, nil
}

func (b *MatrixBuilder) ready() error {
	if b == nil || b.spec.Dimensions() <= 0 {
		return vector.ErrInvalidDimensions
	}
	if b.finalized {
		return ErrMatrixBuilderFinalized
	}
	return nil
}

func (b *MatrixBuilder) appendRow() []float32 {
	dimensions := b.spec.Dimensions()
	start := len(b.values)
	b.values = slices.Grow(b.values, dimensions)
	b.values = b.values[:start+dimensions]
	clear(b.values[start:])
	return b.values[start:]
}

// copyCanonical validates and copies a canonical stored vector in one component
// pass. Callers must provide a destination with the spec dimensions.
func copyCanonical(spec vector.Spec, dst, value []float32) error {
	if spec.Dimensions() <= 0 || !spec.Metric().Valid() {
		return errors.New("vector: invalid spec")
	}
	if len(dst) != spec.Dimensions() || len(value) != spec.Dimensions() {
		return fmt.Errorf("%w: got %d, want %d", vector.ErrDimensionMismatch, len(value), spec.Dimensions())
	}
	// Only unit-length vectors need a norm check.
	var normSquared float64
	for i, component := range value {
		v := float64(component)
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("%w at dimension %d", vector.ErrNonFinite, i)
		}
		if math.Float32bits(component) == 1<<31 {
			return errors.New("vector: value contains negative zero")
		}
		dst[i] = component
		if spec.Normalization() == vector.NormalizationUnitLength {
			normSquared += v * v
		}
	}
	if spec.Normalization() == vector.NormalizationUnitLength && math.Abs(normSquared-1) > 1e-4 {
		return errors.New("vector: value is not unit length")
	}
	return nil
}

package store

import (
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

var ErrMatrixBuilderFinalized = errors.New("vector: matrix builder is finalized")

// Mutable incrementally constructs one immutable Dense. It owns its
// backing storage and validates raw or canonical input at the boundary where it
// enters the store. Seal transfers that storage without rescanning it.
// Copies share the same rows and Seal transition. Concurrent mutations require
// external synchronization.
type Mutable struct {
	state *mutableState
}

type mutableState struct {
	spec      vector.Spec
	values    []float32
	finalized bool
}

// NewMutable creates an empty builder with capacity for rowCapacity rows.
func NewMutable(dimensions int, metric vector.Metric, rowCapacity int) (*Mutable, error) {
	spec, err := vector.NewSpec(dimensions, metric)
	if err != nil {
		return nil, err
	}
	if rowCapacity < 0 || rowCapacity > math.MaxInt/dimensions {
		return nil, vector.ErrDimensionMismatch
	}
	// Allocate the handle and its shared state together. Copies of the handle
	// continue to point to this same state.
	owner := new(struct {
		handle Mutable
		state  mutableState
	})
	owner.state = mutableState{spec: spec, values: make([]float32, 0, rowCapacity*dimensions)}
	owner.handle.state = &owner.state
	return &owner.handle, nil
}

// Append validates, prepares, and appends one raw vector.
func (b *Mutable) Append(value []float32) error {
	if err := b.ready(); err != nil {
		return err
	}
	row := b.state.appendRow()
	if _, err := b.state.spec.PrepareInto(row, value); err != nil {
		b.state.values = b.state.values[:len(b.state.values)-b.state.spec.Dimensions()]
		return err
	}
	return nil
}

// AppendCanonical validates and appends one canonical stored vector. It is for
// untrusted imported representations that claim to already be canonical.
func (b *Mutable) AppendCanonical(value []float32) error {
	if err := b.ready(); err != nil {
		return err
	}
	row := b.state.appendRow()
	if err := copyCanonical(b.state.spec, row, value); err != nil {
		b.state.values = b.state.values[:len(b.state.values)-b.state.spec.Dimensions()]
		return err
	}
	return nil
}

// AppendValue appends a vector previously produced for the same vector spec.
// Compatibility is checked from opaque provenance without rescanning components.
func (b *Mutable) AppendValue(value vector.Value) error {
	if err := b.ready(); err != nil {
		return err
	}
	if err := b.state.spec.ValidateValue(value); err != nil {
		return err
	}
	copy(b.state.appendRow(), components(value))
	return nil
}

// AppendRow copies one trusted row from compatible immutable storage
// without rescanning its components.
func (b *Mutable) AppendRow(matrix *Dense, ordinal vector.Ordinal) error {
	if err := b.ready(); err != nil {
		return err
	}
	if matrix == nil || matrix.spec != b.state.spec {
		return vector.ErrDimensionMismatch
	}
	row, err := matrix.row(ordinal)
	if err != nil {
		return err
	}
	copy(b.state.appendRow(), row)
	return nil
}

// Len returns the number of appended rows.
func (b *Mutable) Len() int {
	if b == nil || b.state == nil {
		return 0
	}
	return len(b.state.values) / b.state.spec.Dimensions()
}

// Seal transfers the backing storage to a Dense. Further appends and seals
// return ErrMatrixBuilderFinalized.
func (b *Mutable) Seal() (*Dense, error) {
	if err := b.ready(); err != nil {
		return nil, err
	}
	values := b.state.values[:len(b.state.values):len(b.state.values)]
	matrix := newDense(b.state.spec, values)
	b.state.values = nil
	b.state.finalized = true
	return matrix, nil
}

func (b *Mutable) ready() error {
	if b == nil || b.state == nil {
		return vector.ErrInvalidDimensions
	}
	if b.state.finalized {
		return ErrMatrixBuilderFinalized
	}
	return nil
}

func (b *mutableState) appendRow() []float32 {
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

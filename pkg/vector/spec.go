package vector

import (
	"errors"
	"fmt"
	"math"
)

var (
	ErrInvalidDimensions = errors.New("vector: invalid dimensions")
	ErrDimensionMismatch = errors.New("vector: dimension mismatch")
	ErrNonFinite         = errors.New("vector: vector contains a non-finite value")
	ErrZeroNorm          = errors.New("vector: zero-norm vector is invalid for cosine distance")
)

// Spec validates and prepares vectors of a fixed dimension for cosine search.
// Use the same Spec to prepare queries and construct their target matrix.
// The zero value is invalid; construct a Spec with NewSpec.
type Spec struct {
	dimensions int
}

// NewSpec creates a cosine vector specification for a positive dimension count.
func NewSpec(dimensions int) (Spec, error) {
	if dimensions <= 0 {
		return Spec{}, fmt.Errorf("%w: Dimensions=%d (min 1)", ErrInvalidDimensions, dimensions)
	}
	return Spec{dimensions: dimensions}, nil
}

// Dimensions is the required component count for both rows and queries.
func (s Spec) Dimensions() int { return s.dimensions }

// Prepare returns an owned unit-length copy of value with signed zeros
// canonicalized. It rejects non-finite components and zero-norm vectors.
func (s Spec) Prepare(value []float32) (Vector, error) {
	normSquared, err := s.validate(value)
	if err != nil {
		return Vector{}, err
	}

	components := make([]float32, len(value))
	return normalizeInto(components, value, normSquared), nil
}

// ValidateVector checks the dimensions without rescanning the prepared components.
func (s Spec) ValidateVector(value Vector) error {
	if s.dimensions <= 0 {
		return fmt.Errorf("%w: uninitialized spec", ErrDimensionMismatch)
	}
	if len(value.components) != s.dimensions {
		return fmt.Errorf("%w: got %d, want %d", ErrDimensionMismatch, len(value.components), s.dimensions)
	}
	return nil
}

// PrepareInto validates value and writes its copied, canonicalized, normalized
// representation into dst without allocating. It returns a Vector view over
// dst, which must not be mutated while that Vector is in use. dst must
// have Spec.Dimensions elements and may alias value.
func (s Spec) PrepareInto(dst, value []float32) (Vector, error) {
	if len(dst) != s.dimensions {
		return Vector{}, fmt.Errorf("%w: destination has %d, want %d", ErrDimensionMismatch, len(dst), s.dimensions)
	}
	normSquared, err := s.validate(value)
	if err != nil {
		return Vector{}, err
	}
	return normalizeInto(dst, value, normSquared), nil
}

// Distance validates and prepares both values before calculating their
// distance. Index implementations should prepare stored vectors and queries
// once, then use Vector-aware matrix operations in their hot loops.
func (s Spec) Distance(a, b []float32) (float64, error) {
	valueA, err := s.Prepare(a)
	if err != nil {
		return 0, err
	}
	valueB, err := s.Prepare(b)
	if err != nil {
		return 0, err
	}
	return float32Distances(valueA.components, valueB.components)[0], nil
}

func (s Spec) validate(value []float32) (float64, error) {
	if s.dimensions <= 0 {
		return 0, fmt.Errorf("%w: uninitialized spec", ErrInvalidDimensions)
	}
	if len(value) != s.dimensions {
		return 0, fmt.Errorf("%w: got %d, want %d", ErrDimensionMismatch, len(value), s.dimensions)
	}
	var normSquared float64
	for i, component := range value {
		v := float64(component)
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, fmt.Errorf("%w at dimension %d", ErrNonFinite, i)
		}
		normSquared += v * v
	}
	if normSquared == 0 {
		return 0, ErrZeroNorm
	}
	return normSquared, nil
}

func normalizeInto(dst, value []float32, normSquared float64) Vector {
	copy(dst, value)
	inverseNorm := 1 / math.Sqrt(normSquared)
	for i := range dst {
		dst[i] = float32(float64(dst[i]) * inverseNorm)
		if dst[i] == 0 {
			// Canonicalize negative zero to positive zero.
			dst[i] = 0
		}
	}
	return Vector{components: dst}
}

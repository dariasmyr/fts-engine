package vector

import (
	"errors"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/dense"
)

var (
	ErrInvalidDimensions = errors.New("vector: dimensions must be positive")
	ErrUnsupportedMetric = errors.New("vector: unsupported metric")
	ErrDimensionMismatch = errors.New("vector: dimension mismatch")
	ErrNonFinite         = errors.New("vector: vector contains a non-finite value")
	ErrZeroNorm          = errors.New("vector: zero-norm vector is invalid for cosine distance")
)

// Spec contains vector validation and distance operations for one dimension
// count and metric combination. It contains no vectors, bytes, or persistent state.
// Applications building an index should normally construct a matrix.Matrix instead.
// The zero value is invalid; construct a Spec with NewSpec.
type Spec struct {
	dimensions    int
	metric        Metric
	normalization Normalization
}

// NewSpec creates vector validation, normalization, and distance operations
// for one dimension-count/metric combination.
func NewSpec(dimensions int, metric Metric) (Spec, error) {
	if dimensions <= 0 {
		return Spec{}, ErrInvalidDimensions
	}
	if !metric.Valid() {
		return Spec{}, fmt.Errorf("%w: %d", ErrUnsupportedMetric, metric)
	}

	normalization := NormalizationNone
	if metric == MetricCosine {
		normalization = NormalizationUnitLength
	}
	return Spec{dimensions: dimensions, metric: metric, normalization: normalization}, nil
}

func (s Spec) Dimensions() int { return s.dimensions }

func (s Spec) Metric() Metric { return s.metric }

func (s Spec) Normalization() Normalization { return s.normalization }

// Prepare validates value, creates an owned defensive copy,
// canonicalizes signed zero, and applies the spec's storage normalization.
// Later caller mutations therefore cannot change the returned value.
func (s Spec) Prepare(value []float32) (Value, error) {
	normSquared, err := s.validate(value)
	if err != nil {
		return Value{}, err
	}

	components := make([]float32, len(value))
	s.prepareIntoValidated(components, value, normSquared)
	return Value(dense.Prepared(components, s.metric, s.normalization)), nil
}

// ValidateValue checks that value belongs to this spec without
// rescanning its components.
func (s Spec) ValidateValue(value Value) error {
	if s.dimensions <= 0 || !s.metric.Valid() ||
		!dense.Value[Metric, Normalization](value).Matches(s.dimensions, s.metric, s.normalization) {
		return ErrDimensionMismatch
	}
	return nil
}

// PrepareInto validates value and writes its copied, canonicalized, normalized
// representation into dst without allocating. It returns a Value view over
// dst, which must not be mutated while that Value is in use. dst must
// have Spec.Dimensions elements and may alias value.
func (s Spec) PrepareInto(dst, value []float32) (Value, error) {
	if len(dst) != s.dimensions {
		return Value{}, fmt.Errorf("%w: destination has %d, want %d", ErrDimensionMismatch, len(dst), s.dimensions)
	}
	normSquared, err := s.validate(value)
	if err != nil {
		return Value{}, err
	}
	s.prepareIntoValidated(dst, value, normSquared)
	return Value(dense.Prepared(dst, s.metric, s.normalization)), nil
}

// Distance validates and prepares both values before calculating their
// distance. Index implementations should prepare stored vectors and queries
// once, then use Value-aware matrix operations in their hot loops.
func (s Spec) Distance(a, b []float32) (float64, error) {
	valueA, err := s.Prepare(a)
	if err != nil {
		return 0, err
	}
	valueB, err := s.Prepare(b)
	if err != nil {
		return 0, err
	}
	a = dense.Value[Metric, Normalization](valueA).Components()
	b = dense.Value[Metric, Normalization](valueB).Components()
	switch s.metric {
	case MetricCosine:
		return dense.CosineDistance(a, b), nil
	case MetricL2Squared:
		return dense.L2Squared(a, b), nil
	default:
		panic("vector: distanceValues called with an invalid Spec")
	}
}

func (s Spec) validate(value []float32) (float64, error) {
	if s.dimensions <= 0 || !s.metric.Valid() {
		return 0, errors.New("vector: invalid spec")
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
		if s.normalization == NormalizationUnitLength {
			normSquared += v * v
		}
	}
	if s.normalization == NormalizationUnitLength {
		if normSquared == 0 {
			return 0, ErrZeroNorm
		}
		if math.IsNaN(normSquared) || math.IsInf(normSquared, 0) {
			return 0, ErrNonFinite
		}
	}
	return normSquared, nil
}

func (s Spec) prepareIntoValidated(dst, value []float32, normSquared float64) {
	copy(dst, value)
	if s.normalization == NormalizationUnitLength {
		// Example:
		// values [3,4]
		// normSquared = 3*3 + 4*4 = 25
		// inverseNorm = 1 / sqrt(25) = 1/5 = 0.2
		// dst[0] = 3 * 0.2 = 0.6
		// dst[1] = 4 * 0.2 = 0.8
		inverseNorm := 1 / math.Sqrt(normSquared)
		for i := range dst {
			dst[i] = float32(float64(dst[i]) * inverseNorm)
		}
	}
	for i := range dst {
		if dst[i] == 0 {
			// Canonicalize negative zero to positive zero.
			dst[i] = 0
		}
	}
}

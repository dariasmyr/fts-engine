package vector

import (
	"fmt"
	"iter"
	"math"
)

// MaxInt8Dimensions bounds the signed int32 accumulator for products up to 127².
const MaxInt8Dimensions = math.MaxInt32 / (127 * 127)

// Int8Matrix stores symmetric per-row cosine codes and their inverse norms.
type Int8Matrix struct {
	spec       Spec
	components []int8
	invNorms   []float32
}

// NewInt8Matrix prepares and quantizes each input row for cosine search.
// The matrix retains only the codes and one inverse norm per row.
func NewInt8Matrix(spec Spec, vectors [][]float32) (*Int8Matrix, error) {
	return NewInt8MatrixFromVectors(spec, len(vectors), func(yield func(Vector, error) bool) {
		scratch := make([]float32, spec.Dimensions())
		for i, row := range vectors {
			value, err := spec.PrepareInto(scratch, row)
			if err != nil {
				yield(Vector{}, fmt.Errorf("int8 row %d: %w", i, err))
				return
			}
			if !yield(value, nil) {
				return
			}
		}
	})
}

// NewInt8MatrixFromVectors quantizes exactly count canonical rows directly into
// their final storage. It never retains a borrowed Vector or renormalizes it.
func NewInt8MatrixFromVectors(spec Spec, count int, values iter.Seq2[Vector, error]) (*Int8Matrix, error) {
	if values == nil {
		return nil, fmt.Errorf("vector: nil row sequence")
	}
	rows, err := newInt8Matrix(spec, count)
	if err != nil {
		return nil, err
	}
	d := spec.Dimensions()
	err = consumeVectors(spec, count, values, func(i int, value Vector) {
		rows.invNorms[i] = encodeInt8(value.components, rows.components[i*d:(i+1)*d])
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func newInt8Matrix(spec Spec, count int) (*Int8Matrix, error) {
	d := spec.Dimensions()
	if d < 1 || d > MaxInt8Dimensions {
		return nil, fmt.Errorf("%w: Int8 Dimensions=%d (1..%d)", ErrInvalidDimensions, d, MaxInt8Dimensions)
	}
	if uint64(count) > math.MaxUint32 || count > math.MaxInt/d || count > math.MaxInt/4 {
		return nil, fmt.Errorf("vector: invalid int8 row count %d", count)
	}
	return &Int8Matrix{spec: spec, components: make([]int8, count*d), invNorms: make([]float32, count)}, nil
}

// Spec reports the dimensions of the encoded rows.
func (r *Int8Matrix) Spec() Spec {
	if r == nil {
		return Spec{}
	}
	return r.spec
}

// Len returns the number of addressable rows.
func (r *Int8Matrix) Len() int {
	if r == nil {
		return 0
	}
	return len(r.invNorms)
}

// int8Vector borrows the codes and inverse norm of a stored row or cached query.
type int8Vector struct {
	components []int8
	invNorm    float32
}

// encodeInt8 encodes a validated nonzero cosine vector and returns its inverse code norm.
func encodeInt8(src []float32, quantized []int8) float32 {
	var peak float64
	for _, v := range src {
		peak = max(peak, math.Abs(float64(v)))
	}
	mult := 127 / peak
	var sum int32
	for i, v := range src {
		component := int32(max(-127, min(127, math.Round(float64(v)*mult))))
		quantized[i] = int8(component)
		sum += component * component
	}
	return float32(1 / math.Sqrt(float64(sum)))
}

// DistanceQuery encodes q on its first Int8 comparison and reuses the codes across batches.
func (r *Int8Matrix) DistanceQuery(q *Query, to [4]Ordinal, count int) ([4]float64, error) {
	value := q.Vector()
	if err := r.Spec().ValidateVector(value); err != nil {
		return [4]float64{}, err
	}
	if err := validateBatchCount(count); err != nil {
		return [4]float64{}, err
	}
	return r.distanceBatch(q.int8Encoding(), to, count)
}

// int8Encoding is called after validating the source vector and batch width.
func (q *Query) int8Encoding() int8Vector {
	if q.quantized.components == nil {
		src := q.source.components
		codes := make([]int8, len(src))
		q.quantized = int8Vector{components: codes, invNorm: encodeInt8(src, codes)}
	}
	return q.quantized
}

// DistanceRows compares stored codes directly, without reconstructing Float32 rows.
func (r *Int8Matrix) DistanceRows(from Ordinal, to [4]Ordinal, count int) ([4]float64, error) {
	if err := validateBatchCount(count); err != nil {
		return [4]float64{}, err
	}
	left, err := r.row(from)
	if err != nil {
		return [4]float64{}, err
	}
	return r.distanceBatch(left, to, count)
}

// VectorBytes counts row codes and inverse norms, excluding query scratch space.
func (r *Int8Matrix) VectorBytes() uint64 {
	return uint64(len(r.components)) + 4*uint64(len(r.invNorms))
}

// row selects the left operand for Build without copying or re-encoding it.
func (r *Int8Matrix) row(o Ordinal) (int8Vector, error) {
	if uint64(o) >= uint64(r.Len()) {
		return int8Vector{}, fmt.Errorf("%w: ordinal=%d, rows=%d", ErrOrdinalOutOfRange, o, r.Len())
	}
	d := r.spec.Dimensions()
	start := int(o) * d
	return int8Vector{r.components[start : start+d], r.invNorms[o]}, nil
}

// distanceBatch resolves the first count ordinals and scores their rows
// against a stored row or prepared query. Unused results are zero.
func (r *Int8Matrix) distanceBatch(left int8Vector, ordinals [4]Ordinal, count int) ([4]float64, error) {
	var rows [4]int8Vector
	for i := range count {
		row, err := r.row(ordinals[i])
		if err != nil {
			return [4]float64{}, err
		}
		rows[i] = row
	}
	return int8Distances(left, &rows, count), nil
}

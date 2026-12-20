package vector

import (
	"fmt"
	"iter"
)

// Ordinal is a dense index-local vector row number. It is not a durable
// document, chunk, or vector identity.
type Ordinal uint32

// Matrix is an immutable array of prepared rows, safe for concurrent searches.
// DistanceRows compares stored rows; DistanceQuery reuses one external query.
// Both distance methods score the first count ordinals (1–4) in order.
// Unused lanes, and all lanes on error, are zero.
type Matrix interface {
	Len() int
	Spec() Spec
	DistanceRows(from Ordinal, to [4]Ordinal, count int) ([4]float64, error)
	DistanceQuery(q *Query, to [4]Ordinal, count int) ([4]float64, error)
}

// Representation selects the in-memory components, independently of the SVEC
// format. The zero value keeps canonical Float32 components.
type Representation uint8

const (
	Float32 Representation = iota
	Int8                   // Per-vector symmetric quantization.
)

// NewMatrix validates and prepares raw vectors according to spec. Selecting
// Int8 encodes one canonical row at a time without retaining a Float32 matrix.
func NewMatrix(spec Spec, vectors [][]float32, representation Representation) (Matrix, error) {
	var matrix Matrix
	var err error
	switch representation {
	case Float32:
		matrix, err = NewFloat32Matrix(spec, vectors)
	case Int8:
		matrix, err = NewInt8Matrix(spec, vectors)
	default:
		return nil, fmt.Errorf("vector: unknown matrix representation %d", representation)
	}
	if err != nil {
		return nil, err
	}
	return matrix, nil
}

// RowRef selects one physical row without decoding it.
type RowRef struct {
	Matrix  Matrix
	Ordinal Ordinal
}

// CopyRows builds a matrix from exactly count selected rows of the same spec
// and representation. Int8 codes and inverse norms are copied bit-for-bit.
func CopyRows(spec Spec, count int, representation Representation, rows iter.Seq2[RowRef, error]) (Matrix, error) {
	var dst Matrix
	var put func(int, RowRef) error
	switch representation {
	case Float32:
		m, err := newFloat32Matrix(spec, count)
		if err != nil {
			return nil, err
		}
		dst = m
		put = func(i int, ref RowRef) error {
			src, ok := ref.Matrix.(*Float32Matrix)
			if !ok {
				return fmt.Errorf("%w: got %T, want Float32", ErrDimensionMismatch, ref.Matrix)
			}
			if src.Spec() != spec {
				return fmt.Errorf("%w: got %d, want %d", ErrDimensionMismatch, src.Spec().Dimensions(), spec.Dimensions())
			}
			row, err := src.row(ref.Ordinal)
			if err == nil {
				copy(m.rowAt(Ordinal(i)), row)
			}
			return err
		}
	case Int8:
		m, err := newInt8Matrix(spec, count)
		if err != nil {
			return nil, err
		}
		dst = m
		put = func(i int, ref RowRef) error {
			src, ok := ref.Matrix.(*Int8Matrix)
			if !ok {
				return fmt.Errorf("%w: got %T, want Int8", ErrDimensionMismatch, ref.Matrix)
			}
			if src.Spec() != spec {
				return fmt.Errorf("%w: got %d, want %d", ErrDimensionMismatch, src.Spec().Dimensions(), spec.Dimensions())
			}
			row, err := src.row(ref.Ordinal)
			if err != nil {
				return err
			}
			copy(m.components[i*spec.dimensions:], row.components)
			m.invNorms[i] = row.invNorm
			return nil
		}
	default:
		return nil, fmt.Errorf("vector: unknown representation %d", representation)
	}
	if rows == nil {
		return nil, fmt.Errorf("vector: nil row sequence")
	}
	i := 0
	for ref, err := range rows {
		if err != nil {
			return nil, err
		}
		if i >= count {
			return nil, fmt.Errorf("vector: more than %d rows", count)
		}
		if err := put(i, ref); err != nil {
			return nil, fmt.Errorf("copy row %d: %w", i, err)
		}
		i++
	}
	if i != count {
		return nil, fmt.Errorf("vector: got %d rows, want %d", i, count)
	}
	return dst, nil
}

// validateBatchCount checks the width before ordinals are resolved.
func validateBatchCount(count int) error {
	if count < 1 || count > 4 {
		return fmt.Errorf("vector: invalid batch count: %d", count)
	}
	return nil
}

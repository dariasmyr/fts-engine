package vector

import (
	"errors"
	"iter"
	"slices"
	"testing"
)

func TestFloat32MatrixFromVectors(t *testing.T) {
	spec, _ := NewSpec(2)
	buffer := make([]float32, 2)
	m, err := NewFloat32MatrixFromVectors(spec, 2, func(yield func(Vector, error) bool) {
		for _, raw := range [][]float32{{3, 4}, {0, 1}} {
			if !yield(spec.PrepareInto(buffer, raw)) {
				return
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	clear(buffer)
	if !slices.Equal(m.values, []float32{0.6, 0.8, 0, 1}) {
		t.Fatalf("copied rows = %v", m.values)
	}
}

func TestMatricesFromVectorsRejectIncompleteMatrix(t *testing.T) {
	spec, _ := NewSpec(2)
	value, _ := spec.Prepare([]float32{1, 0})
	fail := errors.New("source failed")
	for _, tc := range []struct {
		name  string
		count int
		rows  iter.Seq2[Vector, error]
		want  error
	}{
		{"missing", 1, func(func(Vector, error) bool) {}, nil},
		{"extra", 0, func(yield func(Vector, error) bool) { yield(value, nil) }, nil},
		{"invalid value", 1, func(yield func(Vector, error) bool) { yield(Vector{}, nil) }, ErrDimensionMismatch},
		{"source error", 2, func(yield func(Vector, error) bool) {
			if yield(value, nil) {
				yield(Vector{}, fail)
			}
		}, fail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := NewFloat32MatrixFromVectors(spec, tc.count, tc.rows)
			if m != nil || err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("Float32 matrix = %v, err = %v", m, err)
			}
			int8Matrix, err := NewInt8MatrixFromVectors(spec, tc.count, tc.rows)
			if int8Matrix != nil || err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("Int8 matrix = %v, err = %v", int8Matrix, err)
			}
		})
	}
}

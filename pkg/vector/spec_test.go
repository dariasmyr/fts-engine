package vector_test

import (
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestSpecDistances(t *testing.T) {
	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		target []float32
		want   float64
	}{
		{[]float32{2, 0}, 0}, {[]float32{0, 3}, 1}, {[]float32{-4, 0}, 2},
	} {
		got, err := spec.Distance([]float32{1, 0}, tc.target)
		if err != nil || got != tc.want {
			t.Fatalf("Distance(%v): got %v, %v; want %v", tc.target, got, err, tc.want)
		}
	}
}

func TestSpecPrepareCopiesAndValidates(t *testing.T) {
	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	source := []float32{3, 4}
	value, err := spec.Prepare(source)
	if err != nil {
		t.Fatal(err)
	}
	source[0] = 0
	row := valueRow(t, spec, value)
	if !slices.Equal(row, []float32{0.6, 0.8}) {
		t.Fatalf("value row = %v, want normalized defensive copy", row)
	}
	if err := spec.ValidateVector(value); err != nil {
		t.Fatalf("ValidateVector() error = %v", err)
	}
	otherSpec, err := vector.NewSpec(3)
	if err != nil {
		t.Fatal(err)
	}
	if err := otherSpec.ValidateVector(value); !errors.Is(err, vector.ErrDimensionMismatch) {
		t.Fatalf("ValidateVector() error = %v, want ErrDimensionMismatch", err)
	}
	if _, err := spec.Prepare([]float32{0, 0}); !errors.Is(err, vector.ErrZeroNorm) {
		t.Fatalf("Prepare(zero) error = %v, want ErrZeroNorm", err)
	}
	if _, err := spec.Prepare([]float32{float32(math.NaN()), 1}); !errors.Is(err, vector.ErrNonFinite) {
		t.Fatalf("Prepare(NaN) error = %v, want ErrNonFinite", err)
	}
}

func TestSpecPrepareIntoReturnsValueView(t *testing.T) {
	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]float32, 2)
	value, err := spec.PrepareInto(dst, []float32{3, 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := spec.ValidateVector(value); err != nil {
		t.Fatalf("ValidateVector() error = %v", err)
	}
	row := valueRow(t, spec, value)
	if !slices.Equal(row, []float32{0.6, 0.8}) {
		t.Fatalf("value row = %v, want normalized destination", row)
	}
}

func valueRow(t *testing.T, spec vector.Spec, value vector.Vector) []float32 {
	t.Helper()
	dense, err := vector.NewFloat32MatrixFromVectors(spec, 1, func(yield func(vector.Vector, error) bool) {
		yield(value, nil)
	})
	if err != nil {
		t.Fatal(err)
	}
	row := make([]float32, spec.Dimensions())
	if err := dense.ReadInto(t.Context(), 0, row); err != nil {
		t.Fatal(err)
	}
	return row
}

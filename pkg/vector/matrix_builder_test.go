package vector_test

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestMatrixBuilderBuildsRawRows(t *testing.T) {
	builder, err := vector.NewMatrixBuilder(2, vector.MetricCosine, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := builder.Add([]float32{3, 4}); err != nil {
		t.Fatal(err)
	}
	if err := builder.Add([]float32{0, 2}); err != nil {
		t.Fatal(err)
	}
	matrix, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}

	got := make([]float32, 2)
	if err := matrix.ReadInto(t.Context(), 0, got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []float32{0.6, 0.8}) {
		t.Fatalf("row = %v, want [0.6 0.8]", got)
	}
	if _, err := builder.Build(); !errors.Is(err, vector.ErrMatrixBuilderFinalized) {
		t.Fatalf("second Build() error = %v, want ErrMatrixBuilderFinalized", err)
	}
}

func TestMatrixBuilderValidatesCanonicalRows(t *testing.T) {
	tests := []struct {
		name   string
		metric vector.Metric
		value  []float32
	}{
		{name: "shape mismatch", metric: vector.MetricL2Squared, value: []float32{1}},
		{name: "non-finite", metric: vector.MetricL2Squared, value: []float32{1, float32(math.NaN())}},
		{name: "negative zero", metric: vector.MetricL2Squared, value: []float32{1, math.Float32frombits(1 << 31)}},
		{name: "non-unit cosine", metric: vector.MetricCosine, value: []float32{1, 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder, err := vector.NewMatrixBuilder(2, test.metric, 1)
			if err != nil {
				t.Fatal(err)
			}
			if err := builder.AddCanonical(test.value); err == nil {
				t.Fatal("AddCanonical() accepted an invalid canonical row")
			}
		})
	}
}

func TestMatrixBuilderAddsValuesAndRows(t *testing.T) {
	spec, err := vector.NewSpec(2, vector.MetricCosine)
	if err != nil {
		t.Fatal(err)
	}
	value, err := spec.Prepare([]float32{3, 4})
	if err != nil {
		t.Fatal(err)
	}
	builder, err := vector.NewMatrixBuilder(2, vector.MetricCosine, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := builder.AddValue(value); err != nil {
		t.Fatal(err)
	}
	matrix, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}

	copyBuilder, err := vector.NewMatrixBuilder(2, vector.MetricCosine, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := copyBuilder.AddRow(matrix, 0); err != nil {
		t.Fatal(err)
	}
	copied, err := copyBuilder.Build()
	if err != nil {
		t.Fatal(err)
	}
	row := make([]float32, 2)
	if err := copied.ReadInto(t.Context(), 0, row); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(row, []float32{0.6, 0.8}) {
		t.Fatalf("copied row = %v, want [0.6 0.8]", row)
	}
}

func newCanonicalTestMatrix(dimensions int, metric vector.Metric, values []float32) (*vector.Matrix, error) {
	if dimensions <= 0 || len(values)%dimensions != 0 {
		return nil, vector.ErrDimensionMismatch
	}
	builder, err := vector.NewMatrixBuilder(dimensions, metric, len(values)/dimensions)
	if err != nil {
		return nil, err
	}
	for row := range len(values) / dimensions {
		start := row * dimensions
		if err := builder.AddCanonical(values[start : start+dimensions]); err != nil {
			return nil, fmt.Errorf("row %d: %w", row, err)
		}
	}
	return builder.Build()
}

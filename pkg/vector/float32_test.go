package vector_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestDistanceInputValidation(t *testing.T) {
	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	m, err := vector.NewFloat32Matrix(spec, [][]float32{{1, 0}})
	if err != nil {
		t.Fatal(err)
	}
	query, err := m.Spec().Prepare([]float32{1, 0})
	if err != nil {
		t.Fatal(err)
	}
	otherSpec, err := vector.NewSpec(1)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := otherSpec.Prepare([]float32{1})
	if err != nil {
		t.Fatal(err)
	}
	foreignQuery := vector.NewQuery(foreign)
	if _, err := m.DistanceQuery(&foreignQuery, [4]vector.Ordinal{}, 1); !errors.Is(err, vector.ErrDimensionMismatch) {
		t.Fatalf("DistanceQuery with foreign spec: %v", err)
	}
	q := vector.NewQuery(query)
	rows := [4]vector.Ordinal{0, 1}
	if _, err := m.DistanceRows(0, [4]vector.Ordinal{1}, 1); !errors.Is(err, vector.ErrOrdinalOutOfRange) {
		t.Fatalf("DistanceRows with invalid ordinal: %v", err)
	}
	if got, err := m.DistanceQuery(&q, rows, 2); got != ([4]float64{}) || !errors.Is(err, vector.ErrOrdinalOutOfRange) {
		t.Fatalf("DistanceQuery with invalid ordinal: %v, %v", got, err)
	}
	if got, err := m.DistanceRows(0, rows, 2); got != ([4]float64{}) || !errors.Is(err, vector.ErrOrdinalOutOfRange) {
		t.Fatalf("DistanceRows with invalid ordinal: %v, %v", got, err)
	}
	for _, count := range []int{-1, 0, 5} {
		if _, err := m.DistanceQuery(&q, rows, count); err == nil {
			t.Fatalf("DistanceQuery accepted count %d", count)
		}
		if _, err := m.DistanceRows(0, rows, count); err == nil {
			t.Fatalf("DistanceRows accepted count %d", count)
		}
	}
	for _, x := range []float32{float32(math.NaN()), float32(math.Inf(1))} {
		if _, err := m.Spec().Distance([]float32{1, 0}, []float32{x, 0}); !errors.Is(err, vector.ErrNonFinite) {
			t.Fatalf("Spec.Distance accepted non-finite component %v: %v", x, err)
		}
	}
}

func TestFloat32MatrixDistanceDoesNotAllocate(t *testing.T) {
	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	m, err := vector.NewFloat32Matrix(spec, [][]float32{{1, 0}, {0, 1}})
	if err != nil {
		t.Fatal(err)
	}
	query, err := m.Spec().Prepare([]float32{1, 0})
	if err != nil {
		t.Fatal(err)
	}
	q := vector.NewQuery(query)
	ordinals := [4]vector.Ordinal{0, 1, 0, 1}
	if got := testing.AllocsPerRun(100, func() {
		for count := 1; count <= len(ordinals); count++ {
			_, _ = m.DistanceQuery(&q, ordinals, count)
			_, _ = m.DistanceRows(0, ordinals, count)
		}
	}); got != 0 {
		t.Fatalf("Float32Matrix distance methods allocated %g times per run", got)
	}
}

func TestFloat32MatrixStoresCanonicalRowsWithoutAliasing(t *testing.T) {
	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	input := [][]float32{{3, 4}, {0, 2}}
	source, err := vector.NewFloat32Matrix(spec, input)
	if err != nil {
		t.Fatal(err)
	}
	input[0][0] = 100

	got := make([]float32, 2)
	if err := source.ReadInto(context.Background(), 0, got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []float32{0.6, 0.8}) {
		t.Fatalf("canonical row = %v", got)
	}
	got[0] = 99
	if err := source.ReadInto(context.Background(), 0, got); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []float32{0.6, 0.8}) {
		t.Fatalf("stored row changed after destination mutation = %v", got)
	}
}

func TestFloat32MatrixDistanceRowsBatchMatchesScalar(t *testing.T) {
	const dimensions = 13
	vectors := make([][]float32, 5)
	for row := range vectors {
		vectors[row] = make([]float32, dimensions)
		for dimension := range vectors[row] {
			vectors[row][dimension] = float32(math.Sin(float64((row + 1) * (dimension + 1))))
		}
	}
	spec, err := vector.NewSpec(dimensions)
	if err != nil {
		t.Fatal(err)
	}
	dense, err := vector.NewFloat32Matrix(spec, vectors)
	if err != nil {
		t.Fatal(err)
	}
	ordinals := [4]vector.Ordinal{1, 2, 3, 4}
	for count := 1; count <= len(ordinals); count++ {
		distances, distanceErr := dense.DistanceRows(0, ordinals, count)
		if distanceErr != nil {
			t.Fatal(distanceErr)
		}
		for i := range count {
			want, scalarErr := dense.DistanceRows(0, [4]vector.Ordinal{ordinals[i]}, 1)
			if scalarErr != nil {
				t.Fatal(scalarErr)
			}
			if distances[i] != want[0] {
				t.Fatalf("count %d distance %d = %.17g, scalar = %.17g", count, i, distances[i], want[0])
			}
		}
	}
}

func TestFloat32MatrixDistanceQueryBatchMatchesScalar(t *testing.T) {
	const dimensions = 13
	vectors := make([][]float32, 4)
	for row := range vectors {
		vectors[row] = make([]float32, dimensions)
		for dimension := range vectors[row] {
			vectors[row][dimension] = float32(math.Sin(float64((row + 1) * (dimension + 1))))
		}
	}
	query := make([]float32, dimensions)
	for dimension := range query {
		query[dimension] = float32(math.Cos(float64(dimension + 1)))
	}
	spec, err := vector.NewSpec(dimensions)
	if err != nil {
		t.Fatal(err)
	}
	dense, err := vector.NewFloat32Matrix(spec, vectors)
	if err != nil {
		t.Fatal(err)
	}
	value, err := spec.Prepare(query)
	if err != nil {
		t.Fatal(err)
	}
	q := vector.NewQuery(value)
	ordinals := [4]vector.Ordinal{0, 1, 2, 3}
	for count := 1; count <= len(ordinals); count++ {
		distances, batchErr := dense.DistanceQuery(&q, ordinals, count)
		if batchErr != nil {
			t.Fatal(batchErr)
		}
		for i := range count {
			want, scalarErr := spec.Distance(query, vectors[ordinals[i]])
			if scalarErr != nil {
				t.Fatal(scalarErr)
			}
			if distances[i] != want {
				t.Fatalf("count %d distance %d = %.17g, scalar = %.17g", count, i, distances[i], want)
			}
		}
	}
}

func TestFloat32MatrixDistanceScalarAndBatchReference(t *testing.T) {
	for _, dimensions := range []int{2, 7, 8, 9, 13, 17} {
		t.Run(fmt.Sprintf("dimensions=%d", dimensions), func(t *testing.T) {
			pair := func(x, y float32) []float32 {
				row := make([]float32, dimensions)
				row[0], row[dimensions-1] = x, y
				return row
			}
			query := pair(3, 4)
			rows := [][]float32{query, pair(-3, -4), pair(-4, 3), pair(4, -3)}
			// The cosine of each pair can be worked out exactly.
			// Cosine storage rounds 3/5 and 4/5 to float32. Their squared
			// norm exceeds one, so lanes 0 and 1 also check both clamps.
			want := [4]float64{0, 2, 1, 1}
			spec, err := vector.NewSpec(dimensions)
			if err != nil {
				t.Fatal(err)
			}
			m, err := vector.NewFloat32Matrix(spec, rows)
			if err != nil {
				t.Fatal(err)
			}
			prepared, err := m.Spec().Prepare(query)
			if err != nil {
				t.Fatal(err)
			}
			q := vector.NewQuery(prepared)
			for i := range rows {
				got, err := m.Spec().Distance(query, rows[i])
				if err != nil || got != want[i] {
					t.Fatalf("Spec.Distance(row=%d) = %.17g, %v; want %.17g", i, got, err, want[i])
				}
			}
			// Keep all four interesting distances in active lanes even for
			// narrow batches; unused lanes must not resolve their ordinals.
			for count := 1; count <= len(want); count++ {
				for offset := range rows {
					ordinals := [4]vector.Ordinal{4, 4, 4, 4}
					var expected [4]float64
					for lane := range count {
						row := (offset + lane) % len(rows)
						ordinals[lane], expected[lane] = vector.Ordinal(row), want[row]
					}
					got, err := m.DistanceQuery(&q, ordinals, count)
					if err != nil || got != expected {
						t.Fatalf("DistanceQuery(count=%d, offset=%d) = %v, %v; want %v", count, offset, got, err, expected)
					}
					got, err = m.DistanceRows(0, ordinals, count)
					if err != nil || got != expected {
						t.Fatalf("DistanceRows(count=%d, offset=%d) = %v, %v; want %v", count, offset, got, err, expected)
					}
				}
			}
		})
	}
}

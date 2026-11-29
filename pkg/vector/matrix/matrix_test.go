package matrix_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func TestDistanceInputValidation(t *testing.T) {
	m, err := matrix.New(2, vector.MetricCosine, [][]float32{{1, 0}})
	if err != nil {
		t.Fatal(err)
	}
	query, err := m.Spec().Prepare([]float32{1, 0})
	if err != nil {
		t.Fatal(err)
	}
	l2, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := l2.Prepare([]float32{1, 0})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Distance(foreign, 0); !errors.Is(err, vector.ErrDimensionMismatch) {
		t.Fatalf("Distance with foreign spec: %v", err)
	}
	if _, err := m.DistanceBatch(foreign, [4]vector.Ordinal{}, 1); !errors.Is(err, vector.ErrDimensionMismatch) {
		t.Fatalf("DistanceBatch with foreign spec: %v", err)
	}
	rows := [4]vector.Ordinal{0, 1}
	if _, err := m.Distance(query, 1); !errors.Is(err, vector.ErrOrdinalOutOfRange) {
		t.Fatalf("Distance with invalid ordinal: %v", err)
	}
	if _, err := m.DistanceRows(0, 1); !errors.Is(err, vector.ErrOrdinalOutOfRange) {
		t.Fatalf("DistanceRows with invalid ordinal: %v", err)
	}
	if got, err := m.DistanceBatch(query, rows, 2); got != ([4]float64{}) || !errors.Is(err, vector.ErrOrdinalOutOfRange) {
		t.Fatalf("DistanceBatch with invalid ordinal: %v, %v", got, err)
	}
	if got, err := m.DistanceRowsBatch(0, rows, 2); got != ([4]float64{}) || !errors.Is(err, vector.ErrOrdinalOutOfRange) {
		t.Fatalf("DistanceRowsBatch with invalid ordinal: %v, %v", got, err)
	}
	for _, count := range []int{-1, 0, 5} {
		if _, err := m.DistanceBatch(query, rows, count); err == nil {
			t.Fatalf("DistanceBatch accepted count %d", count)
		}
		if _, err := m.DistanceRowsBatch(0, rows, count); err == nil {
			t.Fatalf("DistanceRowsBatch accepted count %d", count)
		}
	}
	for _, x := range []float32{float32(math.NaN()), float32(math.Inf(1))} {
		if _, err := m.Spec().Distance([]float32{1, 0}, []float32{x, 0}); !errors.Is(err, vector.ErrNonFinite) {
			t.Fatalf("Spec.Distance accepted non-finite component %v: %v", x, err)
		}
	}
}

func TestMatrixDistanceDoesNotAllocate(t *testing.T) {
	for _, metric := range []vector.Metric{vector.MetricCosine, vector.MetricL2Squared} {
		t.Run(metric.String(), func(t *testing.T) {
			m, err := matrix.New(2, metric, [][]float32{{1, 0}, {0, 1}})
			if err != nil {
				t.Fatal(err)
			}
			query, err := m.Spec().Prepare([]float32{1, 0})
			if err != nil {
				t.Fatal(err)
			}
			ordinals := [4]vector.Ordinal{0, 1, 0, 1}
			if got := testing.AllocsPerRun(100, func() {
				_, _ = m.Distance(query, 1)
				_, _ = m.DistanceRows(0, 1)
				for count := 1; count <= len(ordinals); count++ {
					_, _ = m.DistanceBatch(query, ordinals, count)
					_, _ = m.DistanceRowsBatch(0, ordinals, count)
				}
			}); got != 0 {
				t.Fatalf("matrix distance methods allocated %g times per run", got)
			}
		})
	}
}

func TestMatrixStoresCanonicalRowsWithoutAliasing(t *testing.T) {
	spec, err := vector.NewSpec(2, vector.MetricCosine)
	if err != nil {
		t.Fatal(err)
	}
	input := [][]float32{{3, 4}, {0, 2}}
	source, err := matrix.New(spec.Dimensions(), spec.Metric(), input)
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

func TestMatrixDistanceRowsBatchMatchesScalar(t *testing.T) {
	const dimensions = 13
	vectors := make([][]float32, 5)
	for row := range vectors {
		vectors[row] = make([]float32, dimensions)
		for dimension := range vectors[row] {
			vectors[row][dimension] = float32(math.Sin(float64((row + 1) * (dimension + 1))))
		}
	}
	for _, metric := range []vector.Metric{vector.MetricCosine, vector.MetricL2Squared} {
		t.Run(metric.String(), func(t *testing.T) {
			matrix, err := matrix.New(dimensions, metric, vectors)
			if err != nil {
				t.Fatal(err)
			}
			ordinals := [4]vector.Ordinal{1, 2, 3, 4}
			for count := 1; count <= len(ordinals); count++ {
				distances, distanceErr := matrix.DistanceRowsBatch(0, ordinals, count)
				if distanceErr != nil {
					t.Fatal(distanceErr)
				}
				for i := range count {
					want, scalarErr := matrix.DistanceRows(0, ordinals[i])
					if scalarErr != nil {
						t.Fatal(scalarErr)
					}
					if distances[i] != want {
						t.Fatalf("count %d distance %d = %.17g, scalar = %.17g", count, i, distances[i], want)
					}
				}
			}
		})
	}
}

func TestMatrixDistanceBatchMatchesScalar(t *testing.T) {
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
	for _, metric := range []vector.Metric{vector.MetricCosine, vector.MetricL2Squared} {
		t.Run(metric.String(), func(t *testing.T) {
			matrix, err := matrix.New(dimensions, metric, vectors)
			if err != nil {
				t.Fatal(err)
			}
			spec, err := vector.NewSpec(dimensions, metric)
			if err != nil {
				t.Fatal(err)
			}
			value, err := spec.Prepare(query)
			if err != nil {
				t.Fatal(err)
			}
			ordinals := [4]vector.Ordinal{0, 1, 2, 3}
			for count := 1; count <= len(ordinals); count++ {
				distances, batchErr := matrix.DistanceBatch(value, ordinals, count)
				if batchErr != nil {
					t.Fatal(batchErr)
				}
				for i := range count {
					want, scalarErr := matrix.Distance(value, ordinals[i])
					if scalarErr != nil {
						t.Fatal(scalarErr)
					}
					if distances[i] != want {
						t.Fatalf("count %d distance %d = %.17g, scalar = %.17g", count, i, distances[i], want)
					}
				}
			}
		})
	}
}

func TestMatrixDistanceScalarAndBatchReference(t *testing.T) {
	for _, metric := range []vector.Metric{vector.MetricCosine, vector.MetricL2Squared} {
		for _, dimensions := range []int{2, 7, 8, 9, 13, 17} {
			t.Run(fmt.Sprintf("%s/dimensions=%d", metric, dimensions), func(t *testing.T) {
				pair := func(x, y float32) []float32 {
					row := make([]float32, dimensions)
					row[0], row[dimensions-1] = x, y
					return row
				}
				query := pair(3, 4)
				rows := [][]float32{query, pair(-3, -4), pair(-4, 3), pair(4, -3)}
				// Dot, norm and L2 for the integer inputs can be worked out exactly.
				// Cosine storage rounds 3/5 and 4/5 to float32. Their squared
				// norm exceeds one, so lanes 0 and 1 also check both clamps.
				want := [4]float64{0, 2, 1, 1}
				if metric == vector.MetricL2Squared {
					want = [4]float64{0, 100, 50, 50}
				}
				m, err := matrix.New(dimensions, metric, rows)
				if err != nil {
					t.Fatal(err)
				}
				prepared, err := m.Spec().Prepare(query)
				if err != nil {
					t.Fatal(err)
				}
				assert := func(path string, got float64, err error, expected float64) {
					t.Helper()
					if err != nil || got != expected {
						t.Fatalf("%s = %.17g, error %v, want %.17g", path, got, err, expected)
					}
				}
				for i := range rows {
					got, err := m.Spec().Distance(query, rows[i])
					assert("Spec.Distance", got, err, want[i])
					got, err = m.Distance(prepared, vector.Ordinal(i))
					assert("Matrix.Distance", got, err, want[i])
					got, err = m.DistanceRows(0, vector.Ordinal(i))
					assert("Matrix.DistanceRows", got, err, want[i])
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
						got, err := m.DistanceBatch(prepared, ordinals, count)
						if err != nil || got != expected {
							t.Fatalf("DistanceBatch(count=%d, offset=%d) = %v, %v; want %v", count, offset, got, err, expected)
						}
						got, err = m.DistanceRowsBatch(0, ordinals, count)
						if err != nil || got != expected {
							t.Fatalf("DistanceRowsBatch(count=%d, offset=%d) = %v, %v; want %v", count, offset, got, err, expected)
						}
					}
				}
			})
		}
	}
}

func TestMatrixCopiesInput(t *testing.T) {
	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}

	copiedInput := [][]float32{{1, 2}}

	copied, err := matrix.New(spec.Dimensions(), spec.Metric(), copiedInput)
	if err != nil {
		t.Fatal(err)
	}

	copiedInput[0][0] = 9

	row := make([]float32, 2)
	if err := copied.ReadInto(context.Background(), 0, row); err != nil {
		t.Fatal(err)
	}

	if !slices.Equal(row, []float32{1, 2}) {
		t.Fatalf("copying constructor row = %v, want [1 2]", row)
	}
}

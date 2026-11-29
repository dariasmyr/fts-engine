package matrix_test

import (
	"context"
	"math"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func TestMatrixStoresCanonicalRowsWithoutAliasing(t *testing.T) {
	spec, err := vector.NewSpec(2, vector.MetricCosine)
	if err != nil {
		t.Fatal(err)
	}
	input := [][]float32{{3, 4}, {0, 2}}
	source, err := matrix.NewMatrix(spec.Dimensions(), spec.Metric(), input)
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
			matrix, err := matrix.NewMatrix(dimensions, metric, vectors)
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
			matrix, err := matrix.NewMatrix(dimensions, metric, vectors)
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

func TestMatrixCopiesInput(t *testing.T) {
	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}

	copiedInput := [][]float32{{1, 2}}

	copied, err := matrix.NewMatrix(spec.Dimensions(), spec.Metric(), copiedInput)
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

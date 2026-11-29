package matrix_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func BenchmarkMatrixDistances(b *testing.B) {
	for _, dimensions := range []int{13, 768} {
		for _, metric := range []vector.Metric{vector.MetricCosine, vector.MetricL2Squared} {
			b.Run(fmt.Sprintf("%s/dimensions=%d", metric, dimensions), func(b *testing.B) {
				rows := make([][]float32, 5)
				for i := range rows {
					rows[i] = make([]float32, dimensions)
					for j := range rows[i] {
						rows[i][j] = float32(math.Sin(float64((i + 1) * (j + 1))))
					}
				}
				m, err := matrix.New(dimensions, metric, rows)
				if err != nil {
					b.Fatal(err)
				}
				query, err := m.Spec().Prepare(rows[0])
				if err != nil {
					b.Fatal(err)
				}
				b.Run("scalar", func(b *testing.B) {
					for b.Loop() {
						if _, err := m.Distance(query, 1); err != nil {
							b.Fatal(err)
						}
					}
				})
				ordinals := [4]vector.Ordinal{1, 2, 3, 4}
				for count := 1; count <= len(ordinals); count++ {
					b.Run(fmt.Sprintf("batch=%d", count), func(b *testing.B) {
						for b.Loop() {
							if _, err := m.DistanceBatch(query, ordinals, count); err != nil {
								b.Fatal(err)
							}
						}
					})
				}
			})
		}
	}
}

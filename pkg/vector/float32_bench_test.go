package vector_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func BenchmarkFloat32MatrixDistances(b *testing.B) {
	for _, dimensions := range []int{13, 768} {
		b.Run(fmt.Sprintf("cosine/dimensions=%d", dimensions), func(b *testing.B) {
			rows := make([][]float32, 5)
			for i := range rows {
				rows[i] = make([]float32, dimensions)
				for j := range rows[i] {
					rows[i][j] = float32(math.Sin(float64((i + 1) * (j + 1))))
				}
			}
			spec, err := vector.NewSpec(dimensions)
			if err != nil {
				b.Fatal(err)
			}
			m, err := vector.NewFloat32Matrix(spec, rows)
			if err != nil {
				b.Fatal(err)
			}
			query, err := m.Spec().Prepare(rows[0])
			if err != nil {
				b.Fatal(err)
			}
			q := vector.NewQuery(query)
			ordinals := [4]vector.Ordinal{1, 2, 3, 4}
			for count := 1; count <= len(ordinals); count++ {
				b.Run(fmt.Sprintf("batch=%d", count), func(b *testing.B) {
					for b.Loop() {
						if _, err := m.DistanceQuery(&q, ordinals, count); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

package hnsw

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

var buildBenchmarkIndex *Index

// BenchmarkBuildDense measures the temporary HNSW build allocation separately
// from the already-materialized immutable vector store.
func BenchmarkBuildDense(b *testing.B) {
	tests := []struct {
		rows       int
		dimensions int
	}{
		{rows: 1_000, dimensions: 384},
		{rows: 1_000, dimensions: 768},
		{rows: 4_000, dimensions: 384},
	}
	for _, test := range tests {
		name := fmt.Sprintf("rows=%d/dimensions=%d", test.rows, test.dimensions)
		b.Run(name, func(b *testing.B) {
			source := newBuildBenchmarkStore(b, test.rows, test.dimensions)
			config := Config{
				Build:  BuildConfig{MaxNeighbors: 16, EfConstruction: 64, Seed: 1},
				Search: SearchConfig{EfSearch: 32, VisitLimit: test.rows},
			}
			b.ReportAllocs()
			for b.Loop() {
				index, err := Build(context.Background(), source, config)
				if err != nil {
					b.Fatal(err)
				}
				buildBenchmarkIndex = index
			}
			b.ReportMetric(float64(test.rows*test.dimensions*4), "source-bytes")
		})
	}
}

func BenchmarkBuildDenseCosine(b *testing.B) {
	const (
		rows       = 1_000
		dimensions = 768
	)
	source := newBuildBenchmarkStore(b, rows, dimensions)
	config := Config{
		Build:  BuildConfig{MaxNeighbors: 16, EfConstruction: 64, Seed: 1},
		Search: SearchConfig{EfSearch: 32, VisitLimit: rows},
	}
	b.ReportAllocs()
	for b.Loop() {
		index, err := Build(context.Background(), source, config)
		if err != nil {
			b.Fatal(err)
		}
		buildBenchmarkIndex = index
	}
	b.ReportMetric(float64(rows*dimensions*4), "source-bytes")
}

func newBuildBenchmarkStore(tb testing.TB, rows, dimensions int) *vector.Float32Matrix {
	tb.Helper()
	spec, err := vector.NewSpec(dimensions)
	if err != nil {
		tb.Fatal(err)
	}
	values := make([]float32, rows*dimensions)
	for row := range rows {
		for dimension := range dimensions {
			values[row*dimensions+dimension] = float32(math.Sin(float64((row + 1) * (dimension + 1))))
		}
		if _, err := spec.PrepareInto(
			values[row*dimensions:(row+1)*dimensions],
			values[row*dimensions:(row+1)*dimensions],
		); err != nil {
			tb.Fatal(err)
		}
	}
	store, err := newCanonicalTestDense(spec, values)
	if err != nil {
		tb.Fatal(err)
	}
	return store
}

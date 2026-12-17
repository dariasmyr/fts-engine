package vectorsearch

import (
	"context"
	"fmt"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/benchmarks/internal/vectorsearch/exact"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func BenchmarkBuildFloat32MatrixSource(b *testing.B) {
	for _, rows := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("rows=%d", rows), func(b *testing.B) {
			const dimensions = 32
			dataset := benchmarkDataset(b, dimensions, rows)
			searcher := benchmarkExactSearcher(b, dataset.Vectors)
			config := hnsw.Config{
				Build:  benchmarkBuildConfig(),
				Search: benchmarkSearchConfig(rows),
			}
			b.ReportAllocs()
			b.SetBytes(int64(rows * dimensions * 4))
			b.ResetTimer()
			for b.Loop() {
				if _, err := hnsw.Build(context.Background(), searcher.Store(), config); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkANNAndExactReference(b *testing.B) {
	const rows, dimensions = 10_000, 32
	dataset := benchmarkDataset(b, dimensions, rows)
	searcher := benchmarkExactSearcher(b, dataset.Vectors)
	reader := benchmarkBuild(b, searcher.Store())
	query := dataset.Queries[0]
	b.Run("ann", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := reader.Search(context.Background(), query, 10, hnsw.QueryConfig{EfSearch: 64}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("exact_reference", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := searcher.Search(context.Background(), query, 10, exact.Options{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkRunQuerySweeps(b *testing.B) {
	config := DefaultConfig()
	config.DatasetKinds = config.DatasetKinds[:1]
	config.MaxNeighbors = config.MaxNeighbors[:1]
	config.EfConstruction = config.EfConstruction[:1]
	config.BuildSeeds = config.BuildSeeds[:1]
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Run(context.Background(), config); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkDataset(b *testing.B, dimensions, rows int) Dataset {
	b.Helper()
	dataset, err := GenerateDataset(DatasetConfig{
		Kind: DatasetUniform, Dimensions: dimensions, Vectors: rows, Queries: 1, Seed: 17,
	})
	if err != nil {
		b.Fatal(err)
	}
	return dataset
}

func benchmarkBuildConfig() hnsw.BuildConfig {
	return hnsw.BuildConfig{
		MaxNeighbors: 4, EfConstruction: 32, Seed: 17,
	}
}

func benchmarkSearchConfig(count int) hnsw.SearchConfig {
	limit := max(1, count)
	return hnsw.SearchConfig{
		EfSearch:   min(8, limit),
		VisitLimit: limit,
	}
}

func benchmarkExactSearcher(t testing.TB, values [][]float32) *exact.Searcher {
	t.Helper()
	searcher, err := exact.New(values, len(values[0]), len(values))
	if err != nil {
		t.Fatal(err)
	}
	return searcher
}

func benchmarkBuild(t testing.TB, source *vector.Float32Matrix) *hnsw.Index {
	t.Helper()
	reader, err := hnsw.Build(
		context.Background(),
		source,
		hnsw.Config{
			Build:  benchmarkBuildConfig(),
			Search: benchmarkSearchConfig(source.Len()),
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

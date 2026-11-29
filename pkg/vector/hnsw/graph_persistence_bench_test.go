package hnsw

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

const (
	benchmarkGraphNodes      = 10_000
	benchmarkGraphDimensions = 16
)

var (
	benchmarkGraphMetadata GraphMetadata
	benchmarkGraph         *Index
)

func BenchmarkWriteGraph(b *testing.B) {
	index, _, vectorRef, _, _ := newGraphBenchmark(b)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		metadata, err := index.WriteGraph(context.Background(), io.Discard, vectorRef)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkGraphMetadata = metadata
	}
}

func BenchmarkReadGraph(b *testing.B) {
	index, vectors, vectorRef, config, limits := newGraphBenchmark(b)
	var encoded bytes.Buffer
	if _, err := index.WriteGraph(context.Background(), &encoded, vectorRef); err != nil {
		b.Fatal(err)
	}
	data := encoded.Bytes()

	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for b.Loop() {
		opened, metadata, err := ReadGraph(context.Background(), data, vectors, vectorRef, limits, config)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkGraph = opened
		benchmarkGraphMetadata = metadata
	}
}

func newGraphBenchmark(b *testing.B) (*Index, *matrix.Matrix, GraphBinding, Config, DecodeLimits) {
	b.Helper()

	rows := make([][]float32, benchmarkGraphNodes)
	for row := range rows {
		rows[row] = make([]float32, benchmarkGraphDimensions)
		for dimension := range rows[row] {
			rows[row][dimension] = float32((row+1)*(dimension+3)%1009) / 1009
		}
	}
	vectors, err := matrix.NewMatrix(benchmarkGraphDimensions, vector.MetricL2Squared, rows)
	if err != nil {
		b.Fatal(err)
	}
	config := Config{
		Build:  BuildConfig{MaxNeighbors: 16, EfConstruction: 64, Seed: 7},
		Search: SearchConfig{EfSearch: 64, VisitLimit: benchmarkGraphNodes},
	}
	index, err := Build(context.Background(), vectors, config)
	if err != nil {
		b.Fatal(err)
	}
	vectorRef := GraphBinding{
		Size:   uint64(benchmarkGraphNodes * benchmarkGraphDimensions * 4),
		SHA256: sha256.Sum256([]byte("benchmark vectors")),
	}
	limits := DecodeLimits{
		MaxGraphBytes:  1 << 30,
		MaxVectorBytes: 1 << 30,
		MaxLinks:       10_000_000,
		MaxDimensions:  benchmarkGraphDimensions,
		MaxVectors:     benchmarkGraphNodes,
	}
	return index, vectors, vectorRef, config, limits
}

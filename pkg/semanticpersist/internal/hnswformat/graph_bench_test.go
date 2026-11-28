package hnswformat

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnswgraph"
)

const (
	benchmarkGraphNodes      = 10_000
	benchmarkGraphDimensions = 16
)

var (
	benchmarkGraphMetadata FileMetadata
	benchmarkGraph         *hnswgraph.Graph
)

func BenchmarkWriteGraphFile(b *testing.B) {
	index, _, vectorRef, _, _ := newGraphBenchmark(b)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		metadata, err := WriteGraphFile(context.Background(), io.Discard, index.Graph(), vectorRef)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkGraphMetadata = metadata
	}
}

func BenchmarkOpenGraphFile(b *testing.B) {
	index, vectors, vectorRef, _, limits := newGraphBenchmark(b)
	var encoded bytes.Buffer
	if _, err := WriteGraphFile(context.Background(), &encoded, index.Graph(), vectorRef); err != nil {
		b.Fatal(err)
	}
	data := encoded.Bytes()

	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for b.Loop() {
		opened, metadata, err := OpenGraphFile(context.Background(), data, vectors, vectorRef, limits)
		if err != nil {
			b.Fatal(err)
		}
		benchmarkGraph = opened
		benchmarkGraphMetadata = metadata
	}
}

func newGraphBenchmark(b *testing.B) (*hnsw.Index, *vector.Matrix, FileRef, hnsw.Config, Config) {
	b.Helper()

	rows := make([][]float32, benchmarkGraphNodes)
	for row := range rows {
		rows[row] = make([]float32, benchmarkGraphDimensions)
		for dimension := range rows[row] {
			rows[row][dimension] = float32((row+1)*(dimension+3)%1009) / 1009
		}
	}
	vectors, err := vector.NewMatrix(benchmarkGraphDimensions, vector.MetricL2Squared, rows)
	if err != nil {
		b.Fatal(err)
	}
	config := hnsw.Config{
		Build:  hnsw.BuildConfig{MaxNeighbors: 16, EfConstruction: 64, Seed: 7},
		Search: hnsw.SearchConfig{EfSearch: 64, VisitLimit: benchmarkGraphNodes},
	}
	index, err := hnsw.Build(context.Background(), vectors, config)
	if err != nil {
		b.Fatal(err)
	}
	vectorRef := FileRef{
		Size:   uint64(benchmarkGraphNodes * benchmarkGraphDimensions * 4),
		SHA256: sha256.Sum256([]byte("benchmark vectors")),
	}
	limits := Config{
		MaxFileBytes:   1 << 30,
		MaxGraphBytes:  1 << 30,
		MaxVectorBytes: 1 << 30,
		MaxGraphLinks:  10_000_000,
		MaxDimensions:  benchmarkGraphDimensions,
		MaxVectors:     benchmarkGraphNodes,
		MaxK:           benchmarkGraphNodes,
	}
	return index, vectors, vectorRef, config, limits
}

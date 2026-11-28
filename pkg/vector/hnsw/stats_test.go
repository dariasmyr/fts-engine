package hnsw_test

import (
	"context"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnswgraph"
)

func TestGraphStats(t *testing.T) {
	t.Parallel()

	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	vectors, err := vector.NewMatrix(spec.Dimensions(), spec.Metric(), [][]float32{{0, 0}, {1, 0}, {3, 0}, {10, 0}})
	if err != nil {
		t.Fatal(err)
	}
	config := hnsw.Config{
		Build:  hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 7},
		Search: hnsw.SearchConfig{EfSearch: 4, VisitLimit: 4},
	}
	index, err := hnsw.Build(context.Background(), vectors, config)
	if err != nil {
		t.Fatal(err)
	}

	graph := index.Graph()
	build := graph.BuildInfo()
	want := hnswgraph.Stats{
		NodeCount:             graph.Levels().Len(),
		Level0LinkCount:       graph.Level0Neighbors().Len(),
		UpperLayerNodeCount:   graph.UpperLinkOffsets().Len() - 1,
		UpperLinkCount:        graph.UpperNeighbors().Len(),
		MaxNeighbors:          build.MaxNeighbors,
		LevelZeroMaxNeighbors: build.LevelZeroMaxNeighbors,
		EfConstruction:        build.EfConstruction,
		Seed:                  build.Seed,
	}
	if got := index.Graph().Stats(); got != want {
		t.Fatalf("Stats() = %+v, want %+v", got, want)
	}
	if got := (*hnswgraph.Graph)(nil).Stats(); got != (hnswgraph.Stats{}) {
		t.Fatalf("nil Stats() = %+v", got)
	}
}

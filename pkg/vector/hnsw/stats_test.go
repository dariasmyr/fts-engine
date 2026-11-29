package hnsw_test

import (
	"context"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func TestGraphStats(t *testing.T) {
	t.Parallel()

	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	vectors, err := matrix.NewMatrix(spec.Dimensions(), spec.Metric(), [][]float32{{0, 0}, {1, 0}, {3, 0}, {10, 0}})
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

	build := index.BuildInfo()
	got := index.Stats()
	if got.NodeCount != vectors.Len() || got.Level0LinkCount <= 0 ||
		got.MaxNeighbors != build.MaxNeighbors ||
		got.LevelZeroMaxNeighbors != build.LevelZeroMaxNeighbors ||
		got.EfConstruction != build.EfConstruction || got.Seed != build.Seed {
		t.Fatalf("Stats() = %+v, build = %+v", got, build)
	}
	if got := (*hnsw.Index)(nil).Stats(); got != (hnsw.Stats{}) {
		t.Fatalf("nil Index.Stats() = %+v", got)
	}
}

package hnsw_test

import (
	"context"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestIndex_TopologyStats(t *testing.T) {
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

	topology := index.Topology()
	build := topology.BuildInfo()
	want := hnsw.TopologyStats{
		NodeCount:             topology.Levels().Len(),
		Level0LinkCount:       topology.Level0Links().Len(),
		UpperLayerNodeCount:   topology.UpperLinkOffsets().Len() - 1,
		UpperLinkCount:        topology.UpperLinks().Len(),
		MaxNeighbors:          build.MaxNeighbors,
		LevelZeroMaxNeighbors: build.LevelZeroMaxNeighbors,
		EfConstruction:        build.EfConstruction,
		Seed:                  build.Seed,
	}
	if got := index.TopologyStats(); got != want {
		t.Fatalf("TopologyStats() = %+v, want %+v", got, want)
	}
	if got := (*hnsw.Index)(nil).TopologyStats(); got != (hnsw.TopologyStats{}) {
		t.Fatalf("nil TopologyStats() = %+v", got)
	}
}

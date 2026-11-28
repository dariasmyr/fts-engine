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

	snapshot := hnsw.Snapshot(index)
	want := hnsw.TopologyStats{
		NodeCount:             len(snapshot.Levels),
		Level0LinkCount:       len(snapshot.Level0Links),
		UpperLayerNodeCount:   len(snapshot.UpperLinkOffsets) - 1,
		UpperLinkCount:        len(snapshot.UpperLinks),
		MaxNeighbors:          snapshot.MaxNeighbors,
		LevelZeroMaxNeighbors: snapshot.LevelZeroMaxNeighbors,
		EfConstruction:        snapshot.EfConstruction,
		Seed:                  snapshot.Seed,
	}
	if got := index.TopologyStats(); got != want {
		t.Fatalf("TopologyStats() = %+v, want %+v", got, want)
	}
	if got := (*hnsw.Index)(nil).TopologyStats(); got != (hnsw.TopologyStats{}) {
		t.Fatalf("nil TopologyStats() = %+v", got)
	}
}

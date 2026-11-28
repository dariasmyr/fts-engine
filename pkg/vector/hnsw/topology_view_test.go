package hnsw_test

import (
	"context"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

var topologyViewSink hnsw.TopologyView

func TestIndex_Topology(t *testing.T) {
	t.Parallel()

	index := newTopologyViewTestIndex(t)
	view := index.Topology()

	if got := view.Dimensions(); got != index.Dimensions() {
		t.Fatalf("Dimensions() = %d, want %d", got, index.Dimensions())
	}
	if got := view.Metric(); got != index.Metric() {
		t.Fatalf("Metric() = %v, want %v", got, index.Metric())
	}
	if got := view.Normalization(); got != index.Normalization() {
		t.Fatalf("Normalization() = %v, want %v", got, index.Normalization())
	}

	build := view.BuildInfo()
	if build.BuildVersion == 0 || build.LevelGeneratorVersion == 0 ||
		build.MaxNeighbors != 2 || build.LevelZeroMaxNeighbors != 4 ||
		build.EfConstruction != 4 || build.Seed != 7 {
		t.Fatalf("BuildInfo() = %+v, want configured build metadata", build)
	}

	entry, hasEntry := view.Entry()
	if !hasEntry || int(entry) >= index.Len() {
		t.Fatalf("Entry() = (%d, %t), nodes = %d", entry, hasEntry, index.Len())
	}

	levels := view.Levels()
	level0Offsets := view.Level0Offsets()
	upperNodeOffsets := view.UpperNodeOffsets()
	if levels.Len() != index.Len() || level0Offsets.Len() != index.Len()+1 || upperNodeOffsets.Len() != index.Len()+1 {
		t.Fatalf(
			"topology lengths = levels:%d level0-offsets:%d upper-node-offsets:%d, nodes:%d",
			levels.Len(), level0Offsets.Len(), upperNodeOffsets.Len(), index.Len(),
		)
	}
	if level0Offsets.At(index.Len()) != uint32(view.Level0Links().Len()) {
		t.Fatal("level-zero offsets do not cover links")
	}
	if view.UpperLinkOffsets().At(view.UpperLinkOffsets().Len()-1) != uint32(view.UpperLinks().Len()) {
		t.Fatal("upper offsets do not cover links")
	}

	levelsCopy := make([]uint8, view.Levels().Len())
	view.Levels().CopyTo(levelsCopy, 0)
	levelsCopy[0]++
	if view.Levels().At(0) == levelsCopy[0] {
		t.Fatal("Levels().CopyTo returned storage that aliases topology")
	}

	linksCopy := make([]uint32, view.Level0Links().Len())
	view.Level0Links().CopyTo(linksCopy, 0)
	linksCopy[0]++
	if view.Level0Links().At(0) == linksCopy[0] {
		t.Fatal("Level0Links().CopyTo returned storage that aliases topology")
	}
}

func TestIndex_TopologyNilIndex(t *testing.T) {
	t.Parallel()

	view := (*hnsw.Index)(nil).Topology()
	if view.Dimensions() != 0 || view.Metric() != 0 || view.Normalization() != 0 {
		t.Fatal("nil index topology has vector metadata")
	}
	if view.BuildInfo() != (hnsw.TopologyBuildInfo{}) {
		t.Fatalf("nil index BuildInfo() = %+v", view.BuildInfo())
	}
	if entry, ok := view.Entry(); entry != 0 || ok {
		t.Fatalf("nil index Entry() = (%d, %t)", entry, ok)
	}
	if view.Levels().Len() != 0 || view.Level0Offsets().Len() != 0 ||
		view.Level0Links().Len() != 0 || view.UpperNodeOffsets().Len() != 0 ||
		view.UpperLinkOffsets().Len() != 0 || view.UpperLinks().Len() != 0 {
		t.Fatal("nil index topology has CSR values")
	}
}

func TestIndex_TopologyDoesNotAllocate(t *testing.T) {
	index := newTopologyViewTestIndex(t)

	allocations := testing.AllocsPerRun(100, func() {
		topologyViewSink = index.Topology()
	})
	if allocations != 0 {
		t.Fatalf("Topology() allocations = %f, want 0", allocations)
	}
}

func newTopologyViewTestIndex(t *testing.T) *hnsw.Index {
	t.Helper()

	vectors, err := vector.NewMatrix(2, vector.MetricL2Squared, [][]float32{{0, 0}, {1, 0}, {3, 0}, {10, 0}})
	if err != nil {
		t.Fatal(err)
	}
	index, err := hnsw.Build(context.Background(), vectors, hnsw.Config{
		Build:  hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 7},
		Search: hnsw.SearchConfig{EfSearch: 4, VisitLimit: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	return index
}

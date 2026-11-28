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
	snapshot := hnsw.Snapshot(index)
	view := index.Topology()

	if got := view.Dimensions(); got != snapshot.Dimensions {
		t.Fatalf("Dimensions() = %d, want %d", got, snapshot.Dimensions)
	}
	if got := view.Metric(); got != snapshot.Metric {
		t.Fatalf("Metric() = %v, want %v", got, snapshot.Metric)
	}
	if got := view.Normalization(); got != snapshot.Normalization {
		t.Fatalf("Normalization() = %v, want %v", got, snapshot.Normalization)
	}

	build := view.BuildInfo()
	if build.BuildVersion != snapshot.BuildVersion ||
		build.LevelGeneratorVersion != snapshot.LevelGeneratorVersion ||
		build.MaxNeighbors != snapshot.MaxNeighbors ||
		build.LevelZeroMaxNeighbors != snapshot.LevelZeroMaxNeighbors ||
		build.EfConstruction != snapshot.EfConstruction ||
		build.Seed != snapshot.Seed {
		t.Fatalf("BuildInfo() = %+v, want snapshot build metadata", build)
	}

	entry, hasEntry := view.Entry()
	if entry != snapshot.Entry || hasEntry != snapshot.HasEntry {
		t.Fatalf("Entry() = (%d, %t), want (%d, %t)", entry, hasEntry, snapshot.Entry, snapshot.HasEntry)
	}

	assertUint8View(t, "Levels", view.Levels(), snapshot.Levels)
	assertUint32View(t, "Level0Offsets", view.Level0Offsets(), snapshot.Level0Offsets)
	assertUint32View(t, "Level0Links", view.Level0Links(), snapshot.Level0Links)
	assertUint32View(t, "UpperNodeOffsets", view.UpperNodeOffsets(), snapshot.UpperNodeOffsets)
	assertUint32View(t, "UpperLinkOffsets", view.UpperLinkOffsets(), snapshot.UpperLinkOffsets)
	assertUint32View(t, "UpperLinks", view.UpperLinks(), snapshot.UpperLinks)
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

func assertUint8View(t *testing.T, name string, got hnsw.Uint8View, want []uint8) {
	t.Helper()
	if got.Len() != len(want) {
		t.Fatalf("%s.Len() = %d, want %d", name, got.Len(), len(want))
	}
	for index, value := range want {
		if got.At(index) != value {
			t.Fatalf("%s.At(%d) = %d, want %d", name, index, got.At(index), value)
		}
	}
}

func assertUint32View(t *testing.T, name string, got hnsw.Uint32View, want []uint32) {
	t.Helper()
	if got.Len() != len(want) {
		t.Fatalf("%s.Len() = %d, want %d", name, got.Len(), len(want))
	}
	for index, value := range want {
		if got.At(index) != value {
			t.Fatalf("%s.At(%d) = %d, want %d", name, index, got.At(index), value)
		}
	}
}

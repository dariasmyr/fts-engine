package hnsw_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/hnswmodel"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestNewFromTopologyPreservesSearchAndOrdinals(t *testing.T) {
	t.Parallel()

	vectors, err := vector.NewMatrix(2, vector.MetricL2Squared, [][]float32{
		{0, 0},
		{1, 0},
		{3, 0},
		{10, 0},
	})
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

	want, err := index.Search(context.Background(), []float32{1.1, 0}, 4, hnsw.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	data := topologyData(index.Topology())
	wantTopology := cloneTopologyData(data)
	restored, err := hnsw.NewFromTopology(data, vectors, config)
	if err != nil {
		t.Fatal(err)
	}
	if got := topologyData(restored.Topology()); !reflect.DeepEqual(got, wantTopology) {
		t.Fatal("NewFromTopology changed validated topology")
	}
	got, err := restored.Search(context.Background(), []float32{1.1, 0}, 4, hnsw.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %+v, want %+v", got, want)
	}
}

func TestNewFromTopologyAcceptsOlderBuildAndRejectsUnknownVersions(t *testing.T) {
	t.Parallel()

	vectors, err := vector.NewMatrix(1, vector.MetricL2Squared, [][]float32{{0}, {1}})
	if err != nil {
		t.Fatal(err)
	}
	config := hnsw.Config{
		Build:  hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 7},
		Search: hnsw.SearchConfig{EfSearch: 4, VisitLimit: 4},
	}
	index, err := hnsw.Build(t.Context(), vectors, config)
	if err != nil {
		t.Fatal(err)
	}
	data := topologyData(index.Topology())
	currentVersion := data.BuildVersion
	if currentVersion < 2 {
		t.Fatalf("current build version = %d, want at least 2", currentVersion)
	}

	older := cloneTopologyData(data)
	older.BuildVersion = currentVersion - 1
	if _, err := hnsw.NewFromTopology(older, vectors, config); err != nil {
		t.Fatalf("NewFromTopology() older compatible build: %v", err)
	}

	future := cloneTopologyData(data)
	future.BuildVersion = currentVersion + 1
	if _, err := hnsw.NewFromTopology(future, vectors, config); err == nil {
		t.Fatal("NewFromTopology() accepted an unknown future build version")
	}

	unknownGenerator := cloneTopologyData(data)
	unknownGenerator.LevelGeneratorVersion++
	if _, err := hnsw.NewFromTopology(unknownGenerator, vectors, config); err == nil {
		t.Fatal("NewFromTopology() accepted an unknown level generator version")
	}
}

func topologyData(topology hnsw.TopologyView) hnswmodel.TopologyData {
	entry, hasEntry := topology.Entry()
	build := topology.BuildInfo()
	return hnswmodel.TopologyData{
		Dimensions:            topology.Dimensions(),
		Metric:                topology.Metric(),
		Normalization:         topology.Normalization(),
		BuildVersion:          build.BuildVersion,
		LevelGeneratorVersion: build.LevelGeneratorVersion,
		MaxNeighbors:          build.MaxNeighbors,
		LevelZeroMaxNeighbors: build.LevelZeroMaxNeighbors,
		EfConstruction:        build.EfConstruction,
		Seed:                  build.Seed,
		Entry:                 entry,
		HasEntry:              hasEntry,
		Levels:                copyUint8Values(topology.Levels()),
		Level0Offsets:         copyUint32Values(topology.Level0Offsets()),
		Level0Links:           copyUint32Values(topology.Level0Links()),
		UpperNodeOffsets:      copyUint32Values(topology.UpperNodeOffsets()),
		UpperLinkOffsets:      copyUint32Values(topology.UpperLinkOffsets()),
		UpperLinks:            copyUint32Values(topology.UpperLinks()),
	}
}

func cloneTopologyData(data hnswmodel.TopologyData) hnswmodel.TopologyData {
	data.Levels = append([]uint8(nil), data.Levels...)
	data.Level0Offsets = append([]uint32(nil), data.Level0Offsets...)
	data.Level0Links = append([]uint32(nil), data.Level0Links...)
	data.UpperNodeOffsets = append([]uint32(nil), data.UpperNodeOffsets...)
	data.UpperLinkOffsets = append([]uint32(nil), data.UpperLinkOffsets...)
	data.UpperLinks = append([]uint32(nil), data.UpperLinks...)
	return data
}

func copyUint8Values(view hnsw.Uint8View) []uint8 {
	values := make([]uint8, view.Len())
	view.CopyTo(values, 0)
	return values
}

func copyUint32Values(view hnsw.Uint32View) []uint32 {
	values := make([]uint32, view.Len())
	view.CopyTo(values, 0)
	return values
}

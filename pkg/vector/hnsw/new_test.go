package hnsw_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnswgraph"
)

func TestNewPreservesSearchAndOrdinals(t *testing.T) {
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
	clonedGraph := cloneGraph(t, index.Graph(), index.Graph().BuildInfo())
	restored, err := hnsw.New(clonedGraph, vectors, config)
	if err != nil {
		t.Fatal(err)
	}
	if got := graphValuesFrom(restored.Graph()); !reflect.DeepEqual(got, graphValuesFrom(index.Graph())) {
		t.Fatal("New changed validated graph")
	}
	got, err := restored.Search(context.Background(), []float32{1.1, 0}, 4, hnsw.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %+v, want %+v", got, want)
	}
}

func TestNewAcceptsOlderBuildAndRejectsUnknownVersions(t *testing.T) {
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
	buildInfo := index.Graph().BuildInfo()
	if buildInfo.BuildVersion < 2 {
		t.Fatalf("current build version = %d, want at least 2", buildInfo.BuildVersion)
	}

	olderBuild := buildInfo
	olderBuild.BuildVersion--
	if _, err := hnsw.New(cloneGraph(t, index.Graph(), olderBuild), vectors, config); err != nil {
		t.Fatalf("New() older compatible build: %v", err)
	}

	futureBuild := buildInfo
	futureBuild.BuildVersion++
	if _, err := hnsw.New(cloneGraph(t, index.Graph(), futureBuild), vectors, config); err == nil {
		t.Fatal("New() accepted an unknown future build version")
	}

	unknownGenerator := buildInfo
	unknownGenerator.LevelGeneratorVersion++
	if _, err := hnsw.New(cloneGraph(t, index.Graph(), unknownGenerator), vectors, config); err == nil {
		t.Fatal("New() accepted an unknown level generator version")
	}
}

func cloneGraph(t *testing.T, graph *hnswgraph.Graph, build hnswgraph.BuildInfo) *hnswgraph.Graph {
	t.Helper()

	entry, hasEntry := graph.Entry()
	cloned, err := hnswgraph.New(
		t.Context(),
		graph.Spec(),
		build,
		entry,
		hasEntry,
		copyUint8Values(graph.Levels()),
		copyUint32Values(graph.Level0Offsets()),
		copyUint32Values(graph.Level0Neighbors()),
		copyUint32Values(graph.UpperNodeOffsets()),
		copyUint32Values(graph.UpperLinkOffsets()),
		copyUint32Values(graph.UpperNeighbors()),
	)
	if err != nil {
		t.Fatal(err)
	}
	return cloned
}

type graphValues struct {
	Spec             vector.Spec
	Build            hnswgraph.BuildInfo
	Entry            uint32
	HasEntry         bool
	Levels           []uint8
	Level0Offsets    []uint32
	Level0Neighbors  []uint32
	UpperNodeOffsets []uint32
	UpperLinkOffsets []uint32
	UpperNeighbors   []uint32
}

func graphValuesFrom(graph *hnswgraph.Graph) graphValues {
	entry, hasEntry := graph.Entry()
	return graphValues{
		Spec:             graph.Spec(),
		Build:            graph.BuildInfo(),
		Entry:            entry,
		HasEntry:         hasEntry,
		Levels:           copyUint8Values(graph.Levels()),
		Level0Offsets:    copyUint32Values(graph.Level0Offsets()),
		Level0Neighbors:  copyUint32Values(graph.Level0Neighbors()),
		UpperNodeOffsets: copyUint32Values(graph.UpperNodeOffsets()),
		UpperLinkOffsets: copyUint32Values(graph.UpperLinkOffsets()),
		UpperNeighbors:   copyUint32Values(graph.UpperNeighbors()),
	}
}

func copyUint8Values(view hnswgraph.Uint8View) []uint8 {
	values := make([]uint8, view.Len())
	view.CopyTo(values, 0)
	return values
}

func copyUint32Values(view hnswgraph.Uint32View) []uint32 {
	values := make([]uint32, view.Len())
	view.CopyTo(values, 0)
	return values
}

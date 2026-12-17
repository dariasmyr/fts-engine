package hnsw

import (
	"context"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestRestorePreservesSearchAndOrdinals(t *testing.T) {
	t.Parallel()

	spec, err := vector.NewSpec(2)

	if err != nil {
		t.Fatal(err)
	}

	vectors, err := vector.NewFloat32Matrix(spec, [][]float32{
		{0, 1},
		{1, 1},
		{3, 1},
		{10, 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		Build:  BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 7},
		Search: SearchConfig{EfSearch: 4, VisitLimit: 4},
	}
	index, err := Build(context.Background(), vectors, config)
	if err != nil {
		t.Fatal(err)
	}

	want, err := index.Search(context.Background(), []float32{1.1, 1}, 4, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	buildInfo := index.BuildInfo()
	restored, err := restoreCloneForTest(t, index, buildInfo, vectors, config)
	if err != nil {
		t.Fatal(err)
	}
	if got := restoredGraphValuesFrom(t, restored); !reflect.DeepEqual(got, restoredGraphValuesFrom(t, index)) {
		t.Fatal("Restore changed validated graph")
	}
	got, err := restored.Search(context.Background(), []float32{1.1, 1}, 4, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search = %+v, want %+v", got, want)
	}
}

func TestRestoreAcceptsOlderBuildAndRejectsUnknownVersions(t *testing.T) {
	t.Parallel()

	spec, err := vector.NewSpec(1)

	if err != nil {
		t.Fatal(err)
	}

	vectors, err := vector.NewFloat32Matrix(spec, [][]float32{{-1}, {1}})
	if err != nil {
		t.Fatal(err)
	}
	config := Config{
		Build:  BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 7},
		Search: SearchConfig{EfSearch: 4, VisitLimit: 4},
	}
	index, err := Build(t.Context(), vectors, config)
	if err != nil {
		t.Fatal(err)
	}
	buildInfo := index.BuildInfo()
	if buildInfo.BuildVersion < 2 {
		t.Fatalf("current build version = %d, want at least 2", buildInfo.BuildVersion)
	}

	olderBuild := buildInfo
	olderBuild.BuildVersion--
	if _, err := restoreCloneForTest(t, index, olderBuild, vectors, config); err != nil {
		t.Fatalf("Restore() older compatible build: %v", err)
	}

	futureBuild := buildInfo
	futureBuild.BuildVersion++
	if _, err := restoreCloneForTest(t, index, futureBuild, vectors, config); err == nil {
		t.Fatal("Restore() accepted an unknown future build version")
	}

	unknownGenerator := buildInfo
	unknownGenerator.LevelGeneratorVersion++
	if _, err := restoreCloneForTest(t, index, unknownGenerator, vectors, config); err == nil {
		t.Fatal("Restore() accepted an unknown level generator version")
	}
}

func restoreCloneForTest(
	t *testing.T,
	index *Index,
	build BuildInfo,
	vectors *vector.Float32Matrix,
	config Config,
) (*Index, error) {
	t.Helper()

	entry, hasEntry := index.graph.Entry()
	return restore(
		t.Context(),
		build,
		entry,
		hasEntry,
		copyValues(index.graph.Levels()),
		copyValues(index.graph.Level0Offsets()),
		copyValues(index.graph.Level0Neighbors()),
		copyValues(index.graph.UpperNodeOffsets()),
		copyValues(index.graph.UpperLinkOffsets()),
		copyValues(index.graph.UpperNeighbors()),
		vectors,
		config,
	)
}

type restoredGraphValues struct {
	Spec             vector.Spec
	Build            BuildInfo
	Entry            uint32
	HasEntry         bool
	Levels           []uint8
	Level0Offsets    []uint32
	Level0Neighbors  []uint32
	UpperNodeOffsets []uint32
	UpperLinkOffsets []uint32
	UpperNeighbors   []uint32
}

func restoredGraphValuesFrom(t *testing.T, index *Index) restoredGraphValues {
	t.Helper()

	entry, hasEntry := index.graph.Entry()
	return restoredGraphValues{
		Spec:             index.graph.Spec(),
		Build:            index.BuildInfo(),
		Entry:            entry,
		HasEntry:         hasEntry,
		Levels:           copyValues(index.graph.Levels()),
		Level0Offsets:    copyValues(index.graph.Level0Offsets()),
		Level0Neighbors:  copyValues(index.graph.Level0Neighbors()),
		UpperNodeOffsets: copyValues(index.graph.UpperNodeOffsets()),
		UpperLinkOffsets: copyValues(index.graph.UpperLinkOffsets()),
		UpperNeighbors:   copyValues(index.graph.UpperNeighbors()),
	}
}

func copyValues[T any](view testValues[T]) []T {
	values := make([]T, view.Len())
	view.CopyTo(values, 0)
	return values
}

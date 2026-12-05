package hnswgraph

import (
	"errors"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestNewTakesOwnershipAndExposesGraph(t *testing.T) {
	t.Parallel()

	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	levels := []uint8{0, 0}
	level0Offsets := []uint32{0, 1, 2}
	level0Neighbors := []uint32{1, 0}
	upperNodeOffsets := []uint32{0, 0, 0}
	upperLinkOffsets := []uint32{0}
	upperNeighbors := []uint32{}
	graph, err := New(
		t.Context(),
		spec,
		testBuildInfo(),
		0,
		true,
		levels,
		level0Offsets,
		level0Neighbors,
		upperNodeOffsets,
		upperLinkOffsets,
		upperNeighbors,
	)
	if err != nil {
		t.Fatal(err)
	}

	if &graph.levels[0] != &levels[0] || &graph.level0Neighbors[0] != &level0Neighbors[0] {
		t.Fatal("New copied graph storage instead of taking ownership")
	}
	if graph.Spec() != spec || graph.Len() != 2 || graph.MaxLevel() != 0 {
		t.Fatalf("graph metadata = spec:%+v nodes:%d max-level:%d", graph.Spec(), graph.Len(), graph.MaxLevel())
	}
	entry, hasEntry := graph.Entry()
	if entry != 0 || !hasEntry {
		t.Fatalf("Entry() = (%d, %t), want (0, true)", entry, hasEntry)
	}
	neighbors, ok := graph.Neighbors(0, 0)
	if !ok || neighbors.Len() != 1 || neighbors.At(0) != 1 {
		t.Fatalf("Neighbors(0, 0) = (%v, %t)", neighbors, ok)
	}
	wantStats := Stats{
		NodeCount:             2,
		Level0LinkCount:       2,
		MaxNeighbors:          2,
		LevelZeroMaxNeighbors: 4,
		EfConstruction:        4,
		Seed:                  7,
	}
	if got := graph.Stats(); got != wantStats {
		t.Fatalf("Stats() = %+v, want %+v", got, wantStats)
	}
}

func TestNewRejectsInvalidGraph(t *testing.T) {
	t.Parallel()

	spec, err := vector.NewSpec(1, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}
	_, err = New(
		t.Context(),
		spec,
		testBuildInfo(),
		0,
		true,
		[]uint8{0, 0},
		[]uint32{0, 0, 0},
		[]uint32{},
		[]uint32{0, 0, 0},
		[]uint32{0},
		[]uint32{},
	)
	if !errors.Is(err, ErrInvalidGraph) {
		t.Fatalf("New() error = %v, want ErrInvalidGraph", err)
	}
}

func testBuildInfo() BuildInfo {
	return BuildInfo{
		BuildVersion:          1,
		LevelGeneratorVersion: 1,
		MaxNeighbors:          2,
		LevelZeroMaxNeighbors: 4,
		EfConstruction:        4,
		Seed:                  7,
	}
}

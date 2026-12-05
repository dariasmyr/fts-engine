package hnsw

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/hnswgraph"
)

// BuildInfo identifies the algorithm and parameters that produced an index.
type BuildInfo struct {
	BuildVersion          uint32
	LevelGeneratorVersion uint32
	MaxNeighbors          int
	LevelZeroMaxNeighbors int
	EfConstruction        int
	Seed                  uint64
}

// Stats describes an index graph without copying its packed arrays.
type Stats struct {
	NodeCount           int
	Level0LinkCount     int
	UpperLayerNodeCount int
	UpperLinkCount      int

	MaxNeighbors          int
	LevelZeroMaxNeighbors int
	EfConstruction        int
	Seed                  uint64
}

// Diagnostics contains aggregate graph topology and storage information.
type Diagnostics struct {
	Build             BuildInfo
	Graph             Stats
	MaxLevel          int
	LevelNodeCounts   []int
	LevelLinkCounts   []int
	ZeroDegreeNodes   int
	ReachableNodes    int
	UnreachableNodes  int
	LevelPlacements   int
	VectorBytes       uint64
	NodeMetadataBytes uint64
	OffsetBytes       uint64
	LinkBytes         uint64
}

func statsFromGraph(graph *hnswgraph.Graph) Stats {
	if graph == nil {
		return Stats{}
	}
	stats := graph.Stats()
	return Stats{
		NodeCount:             stats.NodeCount,
		Level0LinkCount:       stats.Level0LinkCount,
		UpperLayerNodeCount:   stats.UpperLayerNodeCount,
		UpperLinkCount:        stats.UpperLinkCount,
		MaxNeighbors:          stats.MaxNeighbors,
		LevelZeroMaxNeighbors: stats.LevelZeroMaxNeighbors,
		EfConstruction:        stats.EfConstruction,
		Seed:                  stats.Seed,
	}
}

func toInternalBuildInfo(info BuildInfo) hnswgraph.BuildInfo {
	return hnswgraph.BuildInfo{
		BuildVersion:          info.BuildVersion,
		LevelGeneratorVersion: info.LevelGeneratorVersion,
		MaxNeighbors:          info.MaxNeighbors,
		LevelZeroMaxNeighbors: info.LevelZeroMaxNeighbors,
		EfConstruction:        info.EfConstruction,
		Seed:                  info.Seed,
	}
}

func buildInfoFromInternal(info hnswgraph.BuildInfo) BuildInfo {
	return BuildInfo{
		BuildVersion:          info.BuildVersion,
		LevelGeneratorVersion: info.LevelGeneratorVersion,
		MaxNeighbors:          info.MaxNeighbors,
		LevelZeroMaxNeighbors: info.LevelZeroMaxNeighbors,
		EfConstruction:        info.EfConstruction,
		Seed:                  info.Seed,
	}
}

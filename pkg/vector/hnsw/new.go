package hnsw

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnswgraph"
)

// New creates an immutable search index from a graph and its authoritative
// vector matrix.
func New(graph *hnswgraph.Graph, vectors *vector.Matrix, config Config) (*Index, error) {
	if graph == nil || vectors == nil || graph.Spec() != vectors.Spec() || graph.Len() != vectors.Len() {
		return nil, ErrInvalidSource
	}
	buildInfo := graph.BuildInfo()
	build := BuildConfig{
		MaxNeighbors:   buildInfo.MaxNeighbors,
		EfConstruction: buildInfo.EfConstruction,
		Seed:           buildInfo.Seed,
	}
	if err := config.Validate(); err != nil || config.Build != build ||
		buildInfo.LevelZeroMaxNeighbors != buildInfo.MaxNeighbors*2 ||
		buildInfo.BuildVersion == 0 || buildInfo.BuildVersion > buildVersion ||
		buildInfo.LevelGeneratorVersion != levelGeneratorVersion {
		return nil, errInvalidGraph
	}
	return newIndex(graph, vectors, config)
}

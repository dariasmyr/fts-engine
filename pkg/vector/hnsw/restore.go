package hnsw

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/hnswgraph"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

// Restore validates packed graph data and creates an immutable search index
// paired with its authoritative vector matrix. On success it takes ownership
// of all supplied slices; callers must not access or mutate them afterward.
func restore(
	ctx context.Context,
	buildInfo BuildInfo,
	entry uint32,
	hasEntry bool,
	levels []uint8,
	level0Offsets []uint32,
	level0Neighbors []uint32,
	upperNodeOffsets []uint32,
	upperLinkOffsets []uint32,
	upperNeighbors []uint32,
	vectors *store.Dense,
	config Config,
) (*Index, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if vectors == nil {
		return nil, ErrInvalidSource
	}
	graph, err := hnswgraph.New(
		ctx,
		vectors.Spec(),
		toInternalBuildInfo(buildInfo),
		entry,
		hasEntry,
		levels,
		level0Offsets,
		level0Neighbors,
		upperNodeOffsets,
		upperLinkOffsets,
		upperNeighbors,
	)
	if err != nil {
		return nil, err
	}
	if graph.Spec() != vectors.Spec() || graph.Len() != vectors.Len() {
		return nil, ErrInvalidSource
	}
	internalBuildInfo := graph.BuildInfo()
	build := BuildConfig{
		MaxNeighbors:   internalBuildInfo.MaxNeighbors,
		EfConstruction: internalBuildInfo.EfConstruction,
		Seed:           internalBuildInfo.Seed,
	}
	if err = config.Validate(); err != nil || config.Build != build ||
		internalBuildInfo.LevelZeroMaxNeighbors != internalBuildInfo.MaxNeighbors*2 ||
		internalBuildInfo.BuildVersion == 0 || internalBuildInfo.BuildVersion > buildVersion ||
		internalBuildInfo.LevelGeneratorVersion != levelGeneratorVersion {
		return nil, errInvalidGraph
	}
	return newIndex(graph, vectors, config)
}

package hnsw

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/hnswgraph"
)

// restore validates packed graph data and creates an immutable search index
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
	vectors vector.Matrix,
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
		hnswgraph.BuildInfo(buildInfo),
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
	if config.Build != build {
		return nil, fmt.Errorf("%w: stored build=%+v, requested=%+v", ErrInvalidConfig, build, config.Build)
	}
	if internalBuildInfo.BuildVersion > buildVersion || internalBuildInfo.LevelGeneratorVersion != levelGeneratorVersion {
		return nil, fmt.Errorf("%w: build=%d (max %d), level generator=%d (expected %d)", ErrUnsupportedGraphVersion,
			internalBuildInfo.BuildVersion, buildVersion, internalBuildInfo.LevelGeneratorVersion, levelGeneratorVersion)
	}
	return newIndex(graph, vectors, config)
}

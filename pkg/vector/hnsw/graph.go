package hnsw

import (
	"context"
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/hnswgraph"
)

// nodeOrdinal is always equal to the corresponding vector.Ordinal.
type nodeOrdinal = uint32

func packGraph(
	ctx context.Context,
	spec vector.Spec,
	build hnswgraph.BuildInfo,
	mutable mutableGraph,
) (*hnswgraph.Graph, error) {
	levels := make([]uint8, len(mutable.nodes))
	level0Offsets := make([]uint32, len(mutable.nodes)+1)
	upperNodeOffsets := make([]uint32, len(mutable.nodes)+1)

	var level0Count, upperPlacementCount, upperNeighborCount uint64
	for nodeIndex, node := range mutable.nodes {
		levels[nodeIndex] = node.level
		level0Offsets[nodeIndex] = uint32(level0Count)
		level0Count += uint64(len(node.links[0]))
		upperNodeOffsets[nodeIndex] = uint32(upperPlacementCount)
		upperPlacementCount += uint64(node.level)
		for level := 1; level <= int(node.level); level++ {
			upperNeighborCount += uint64(len(node.links[level]))
		}
		if level0Count >= math.MaxUint32 || upperPlacementCount >= math.MaxUint32 || upperNeighborCount >= math.MaxUint32 {
			return nil, errInvalidGraph
		}
	}

	level0Offsets[len(mutable.nodes)] = uint32(level0Count)
	upperNodeOffsets[len(mutable.nodes)] = uint32(upperPlacementCount)
	level0Neighbors := make([]uint32, 0, int(level0Count))
	upperLinkOffsets := make([]uint32, int(upperPlacementCount)+1)
	upperNeighbors := make([]uint32, 0, int(upperNeighborCount))

	placement := 0
	for _, node := range mutable.nodes {
		for _, neighbor := range node.links[0] {
			level0Neighbors = append(level0Neighbors, neighbor.node)
		}
		for level := 1; level <= int(node.level); level++ {
			upperLinkOffsets[placement] = uint32(len(upperNeighbors))
			for _, neighbor := range node.links[level] {
				upperNeighbors = append(upperNeighbors, neighbor.node)
			}
			placement++
		}
	}
	upperLinkOffsets[placement] = uint32(len(upperNeighbors))

	packed, err := hnswgraph.New(
		ctx,
		spec,
		build,
		mutable.entry,
		mutable.hasEntry,
		levels,
		level0Offsets,
		level0Neighbors,
		upperNodeOffsets,
		upperLinkOffsets,
		upperNeighbors,
	)
	if err != nil {
		return nil, errInvalidGraph
	}
	return packed, nil
}

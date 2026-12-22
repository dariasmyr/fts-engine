package hnsw

import (
	"context"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

const maxVerifiedLinkWords = (maxSupportedNeighbors*2 + 63) / 64

type neighborSelection struct {
	neighbors      []buildNeighbor
	verifiedCount  int
	distanceChecks uint64
	skippedChecks  uint64
}

func distanceNodes(vectors vector.Matrix, a, c nodeOrdinal) float64 {
	distance, err := vectors.DistanceRows(vector.Ordinal(a), [4]vector.Ordinal{vector.Ordinal(c)}, 1)
	if err != nil {
		panic("vector/hnsw: build state referenced an invalid vector row")
	}
	return distance[0]
}

func distanceNodesBatch(
	vectors vector.Matrix, target nodeOrdinal,
	nodes [4]nodeOrdinal,
	count int,
) [4]float64 {
	ordinals := [4]vector.Ordinal{
		vector.Ordinal(nodes[0]),
		vector.Ordinal(nodes[1]),
		vector.Ordinal(nodes[2]),
		vector.Ordinal(nodes[3]),
	}
	distances, err := vectors.DistanceRows(vector.Ordinal(target), ordinals, count)
	if err != nil {
		panic("vector/hnsw: build state referenced an invalid vector row")
	}
	return distances
}

func invalidateDuplicateVerification(candidates []candidate) {
	// Verification is attached to a link occurrence. Equal node ordinals are
	// indistinguishable after sorting, so recompute their checks conservatively.
	for startDuplicateNode := 0; startDuplicateNode < len(candidates); {
		endDuplicateNode := startDuplicateNode + 1
		for endDuplicateNode < len(candidates) && candidates[endDuplicateNode].node == candidates[startDuplicateNode].node {
			endDuplicateNode++ // extend the duplicate range
		}

		if endDuplicateNode-startDuplicateNode > 1 {
			for i := startDuplicateNode; i < endDuplicateNode; i++ {
				candidates[i].verified = false
			}
		}
		startDuplicateNode = endDuplicateNode
	}
}

func sortNeighbors(ctx context.Context, candidates []candidate) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	slices.SortFunc(candidates, compareCandidates)
	return ctx.Err()
}

func verifiedLinkStorageWords(maxNeighbors int, level int) int {
	return verifiedLinkWordCount(maxNeighbors, 0) + level*verifiedLinkWordCount(maxNeighbors, 1)
}

func verifiedLinkWordCount(maxNeighbors int, level int) int {
	limit := maxNeighbors
	if level == 0 {
		limit *= 2
	}
	return (limit + 63) / 64
}

func verifiedBit(words []uint64, index int) bool {
	word := index / 64
	return word < len(words) && words[word]&(uint64(1)<<uint(index%64)) != 0
}

func setVerifiedBit(words []uint64, index int) {
	words[index/64] |= uint64(1) << uint(index%64)
}

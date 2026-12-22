package hnsw

type buildNeighbor struct {
	node nodeOrdinal
	// distance is measured from the mutable node that owns this link.
	distance float64
}

type mutableNode struct {
	level uint8
	links [][]buildNeighbor
	// verifiedLinkBits is a build-only bit set aligned with links at every level.
	// It is deliberately omitted when mutableGraph is packed into graph.
	verifiedLinkBits []uint64
}

type mutableGraph struct {
	nodes    []mutableNode
	entry    nodeOrdinal
	hasEntry bool
}

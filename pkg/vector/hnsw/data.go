package hnsw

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

package hnsw

import "testing"

const topologyBenchmarkNodes = 100_000

var (
	topologyBenchmarkStats TopologyStats
	topologyBenchmarkView  TopologyView
)

func BenchmarkTopologyInspection(b *testing.B) {
	index := newTopologyBenchmarkIndex(b, topologyBenchmarkNodes)

	b.Run("Stats", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			topologyBenchmarkStats = index.TopologyStats()
		}
	})
	b.Run("View", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			topologyBenchmarkView = index.Topology()
		}
	})
}

func newTopologyBenchmarkIndex(b *testing.B, nodes int) *Index {
	b.Helper()
	upperLayers := nodes / 16
	return &Index{topology: topology{
		build: buildInfo{
			maxNeighbors:          16,
			levelZeroMaxNeighbors: 32,
			efConstruction:        64,
			seed:                  7,
		},
		levels:           make([]uint8, nodes),
		level0Offsets:    make([]uint32, nodes+1),
		level0Neighbors:  make([]nodeOrdinal, nodes*16),
		upperNodeOffsets: make([]uint32, nodes+1),
		upperLinkOffsets: make([]uint32, upperLayers+1),
		upperNeighbors:   make([]nodeOrdinal, upperLayers*8),
	}}
}

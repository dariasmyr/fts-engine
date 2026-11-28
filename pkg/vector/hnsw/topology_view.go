package hnsw

import "github.com/dariasmyr/fts-engine/v2/pkg/vector"

// TopologyView provides read-only, allocation-free access to immutable HNSW
// topology. A view keeps the topology data reachable independently of the
// source Index value.
//
// The zero value is an empty view.
type TopologyView struct {
	topology *topology
	spec     vector.Spec
}

// TopologyBuildInfo identifies the algorithm and parameters that produced a
// topology.
type TopologyBuildInfo struct {
	BuildVersion          uint32
	LevelGeneratorVersion uint32
	MaxNeighbors          int
	LevelZeroMaxNeighbors int
	EfConstruction        int
	Seed                  uint64
}

// Uint8View provides indexed read-only access to a uint8 sequence. At panics
// when index is outside [0, Len), like direct slice indexing.
type Uint8View struct {
	values []uint8
}

// Len returns the sequence length.
func (v Uint8View) Len() int { return len(v.values) }

// At returns the value at index.
func (v Uint8View) At(index int) uint8 { return v.values[index] }

// CopyTo copies values beginning at offset into dst and returns the number of
// copied values. It panics when offset is outside [0, Len], like slice indexing.
func (v Uint8View) CopyTo(dst []uint8, offset int) int {
	return copy(dst, v.values[offset:])
}

// Uint32View provides indexed read-only access to a uint32 sequence. At panics
// when index is outside [0, Len), like direct slice indexing.
type Uint32View struct {
	values []uint32
}

// Len returns the sequence length.
func (v Uint32View) Len() int { return len(v.values) }

// At returns the value at index.
func (v Uint32View) At(index int) uint32 { return v.values[index] }

// CopyTo copies values beginning at offset into dst and returns the number of
// copied values. It panics when offset is outside [0, Len], like slice indexing.
func (v Uint32View) CopyTo(dst []uint32, offset int) int {
	return copy(dst, v.values[offset:])
}

// Topology returns a read-only view of index topology without copying its CSR
// arrays. A nil index returns an empty view.
func (i *Index) Topology() TopologyView {
	if i == nil {
		return TopologyView{}
	}
	var spec vector.Spec
	if i.matrix != nil {
		spec = i.matrix.Spec()
	}
	return TopologyView{topology: &i.topology, spec: spec}
}

// Dimensions returns the vector dimension count associated with the topology.
func (v TopologyView) Dimensions() int {
	if v.topology == nil {
		return 0
	}
	return v.spec.Dimensions()
}

// Metric returns the vector distance metric associated with the topology.
func (v TopologyView) Metric() vector.Metric {
	if v.topology == nil {
		return 0
	}
	return v.spec.Metric()
}

// Normalization returns the stored-vector normalization associated with the
// topology.
func (v TopologyView) Normalization() vector.Normalization {
	if v.topology == nil {
		return 0
	}
	return v.spec.Normalization()
}

// BuildInfo returns the topology construction identity and parameters.
func (v TopologyView) BuildInfo() TopologyBuildInfo {
	if v.topology == nil {
		return TopologyBuildInfo{}
	}
	b := v.topology.build
	return TopologyBuildInfo{
		BuildVersion:          b.buildVersion,
		LevelGeneratorVersion: b.levelGeneratorVersion,
		MaxNeighbors:          b.maxNeighbors,
		LevelZeroMaxNeighbors: b.levelZeroMaxNeighbors,
		EfConstruction:        b.efConstruction,
		Seed:                  b.seed,
	}
}

// Entry returns the entry node ordinal and whether the topology has an entry.
func (v TopologyView) Entry() (uint32, bool) {
	if v.topology == nil || !v.topology.hasEntry {
		return 0, false
	}
	return v.topology.entry, true
}

// Levels returns node maximum levels in ordinal order.
func (v TopologyView) Levels() Uint8View {
	if v.topology == nil {
		return Uint8View{}
	}
	return Uint8View{values: v.topology.levels}
}

// Level0Offsets returns offsets into Level0Links for every node and the final
// sentinel offset.
func (v TopologyView) Level0Offsets() Uint32View {
	if v.topology == nil {
		return Uint32View{}
	}
	return Uint32View{values: v.topology.level0Offsets}
}

// Level0Links returns the packed level-zero neighbor ordinals.
func (v TopologyView) Level0Links() Uint32View {
	if v.topology == nil {
		return Uint32View{}
	}
	return Uint32View{values: v.topology.level0Neighbors}
}

// UpperNodeOffsets returns each node's offset into UpperLinkOffsets and the
// final sentinel offset.
func (v TopologyView) UpperNodeOffsets() Uint32View {
	if v.topology == nil {
		return Uint32View{}
	}
	return Uint32View{values: v.topology.upperNodeOffsets}
}

// UpperLinkOffsets returns offsets into UpperLinks for every upper-level node
// placement and the final sentinel offset.
func (v TopologyView) UpperLinkOffsets() Uint32View {
	if v.topology == nil {
		return Uint32View{}
	}
	return Uint32View{values: v.topology.upperLinkOffsets}
}

// UpperLinks returns the packed upper-level neighbor ordinals.
func (v TopologyView) UpperLinks() Uint32View {
	if v.topology == nil {
		return Uint32View{}
	}
	return Uint32View{values: v.topology.upperNeighbors}
}

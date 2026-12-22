// Package hnswgraph provides the immutable graph structure used by HNSW.
package hnswgraph

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

const maxLevel = 63

// ErrInvalidGraph indicates that graph data violates an HNSW structural
// invariant.
var ErrInvalidGraph = errors.New("invalid HNSW topology")

// BuildInfo identifies the algorithm and parameters that produced a graph.
type BuildInfo struct {
	BuildVersion          uint32
	LevelGeneratorVersion uint32
	MaxNeighbors          int
	LevelZeroMaxNeighbors int
	EfConstruction        int
	Seed                  uint64
}

// Stats describes a graph without copying its CSR arrays.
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

// Graph is an immutable HNSW graph stored as CSR arrays. Graph owns its
// storage and is safe for concurrent reads.
type Graph struct {
	spec  vector.Spec
	build BuildInfo

	levels   []uint8
	entry    uint32
	hasEntry bool

	level0Offsets   []uint32
	level0Neighbors []uint32

	upperNodeOffsets []uint32
	upperLinkOffsets []uint32
	upperNeighbors   []uint32
}

// New validates an HNSW graph and takes ownership of all supplied slices. On
// success, the caller must not access or mutate those slices again.
func New(
	ctx context.Context,
	spec vector.Spec,
	build BuildInfo,
	entry uint32,
	hasEntry bool,
	levels []uint8,
	level0Offsets []uint32,
	level0Neighbors []uint32,
	upperNodeOffsets []uint32,
	upperLinkOffsets []uint32,
	upperNeighbors []uint32,
) (*Graph, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	graph := &Graph{
		spec:             spec,
		build:            build,
		levels:           levels,
		entry:            entry,
		hasEntry:         hasEntry,
		level0Offsets:    level0Offsets,
		level0Neighbors:  level0Neighbors,
		upperNodeOffsets: upperNodeOffsets,
		upperLinkOffsets: upperLinkOffsets,
		upperNeighbors:   upperNeighbors,
	}
	if err := graph.validate(ctx); err != nil {
		return nil, err
	}
	return graph, nil
}

// Len returns the number of graph nodes.
func (g *Graph) Len() int {
	if g == nil {
		return 0
	}
	return len(g.levels)
}

// Spec returns the vector definition associated with the graph.
func (g *Graph) Spec() vector.Spec {
	if g == nil {
		return vector.Spec{}
	}
	return g.spec
}

// BuildInfo returns the graph construction identity and parameters.
func (g *Graph) BuildInfo() BuildInfo {
	if g == nil {
		return BuildInfo{}
	}
	return g.build
}

// Entry returns the entry node ordinal and whether the graph has an entry.
func (g *Graph) Entry() (uint32, bool) {
	if g == nil || !g.hasEntry {
		return 0, false
	}
	return g.entry, true
}

// MaxLevel returns the highest graph level, or 0xff for an empty graph.
func (g *Graph) MaxLevel() uint8 {
	if g == nil || !g.hasEntry {
		return 0xff
	}
	return g.levels[g.entry]
}

// Levels returns node maximum levels in ordinal order.
func (g *Graph) Levels() Uint8View {
	if g == nil {
		return Uint8View{}
	}
	return Uint8View{values: g.levels}
}

// Level0Offsets returns offsets into Level0Neighbors for every node and the
// final sentinel offset.
func (g *Graph) Level0Offsets() Uint32View {
	if g == nil {
		return Uint32View{}
	}
	return Uint32View{values: g.level0Offsets}
}

// Level0Neighbors returns the packed level-zero neighbor ordinals.
func (g *Graph) Level0Neighbors() Uint32View {
	if g == nil {
		return Uint32View{}
	}
	return Uint32View{values: g.level0Neighbors}
}

// UpperNodeOffsets returns each node's offset into UpperLinkOffsets and the
// final sentinel offset.
func (g *Graph) UpperNodeOffsets() Uint32View {
	if g == nil {
		return Uint32View{}
	}
	return Uint32View{values: g.upperNodeOffsets}
}

// UpperLinkOffsets returns offsets into UpperNeighbors for every upper-level
// node placement and the final sentinel offset.
func (g *Graph) UpperLinkOffsets() Uint32View {
	if g == nil {
		return Uint32View{}
	}
	return Uint32View{values: g.upperLinkOffsets}
}

// UpperNeighbors returns the packed upper-level neighbor ordinals.
func (g *Graph) UpperNeighbors() Uint32View {
	if g == nil {
		return Uint32View{}
	}
	return Uint32View{values: g.upperNeighbors}
}

// Neighbors returns a read-only view of one node's neighbors at level.
func (g *Graph) Neighbors(node uint32, level int) (Uint32View, bool) {
	if g == nil || level < 0 || uint64(node) >= uint64(len(g.levels)) || level > int(g.levels[node]) {
		return Uint32View{}, false
	}
	if level == 0 {
		start := g.level0Offsets[node]
		end := g.level0Offsets[int(node)+1]
		return Uint32View{values: g.level0Neighbors[start:end]}, true
	}
	placement := g.upperNodeOffsets[node] + uint32(level-1)
	start := g.upperLinkOffsets[placement]
	end := g.upperLinkOffsets[placement+1]
	return Uint32View{values: g.upperNeighbors[start:end]}, true
}

// Stats returns allocation-free graph metadata.
func (g *Graph) Stats() Stats {
	if g == nil {
		return Stats{}
	}
	return Stats{
		NodeCount:             len(g.levels),
		Level0LinkCount:       len(g.level0Neighbors),
		UpperLayerNodeCount:   len(g.upperLinkOffsets) - 1,
		UpperLinkCount:        len(g.upperNeighbors),
		MaxNeighbors:          g.build.MaxNeighbors,
		LevelZeroMaxNeighbors: g.build.LevelZeroMaxNeighbors,
		EfConstruction:        g.build.EfConstruction,
		Seed:                  g.build.Seed,
	}
}

func (g *Graph) validate(ctx context.Context) error {
	nodes := len(g.levels)
	invalidBuild := g.build.BuildVersion == 0 || g.build.LevelGeneratorVersion == 0 ||
		g.build.MaxNeighbors < 2 || g.build.MaxNeighbors > math.MaxInt/2 ||
		g.build.LevelZeroMaxNeighbors != g.build.MaxNeighbors*2 ||
		g.build.EfConstruction < g.build.MaxNeighbors
	if g.spec.Dimensions() <= 0 || invalidBuild {
		return fmt.Errorf("%w: dimensions=%d, build=%+v", ErrInvalidGraph, g.spec.Dimensions(), g.build)
	}
	if len(g.level0Offsets) != nodes+1 ||
		len(g.upperNodeOffsets) != nodes+1 || len(g.upperLinkOffsets) == 0 {
		return fmt.Errorf("%w: nodes=%d, level0 offsets=%d, upper node offsets=%d, upper link offsets=%d",
			ErrInvalidGraph, nodes, len(g.level0Offsets), len(g.upperNodeOffsets), len(g.upperLinkOffsets))
	}
	if nodes == 0 {
		if g.hasEntry || g.entry != 0 {
			return fmt.Errorf("%w: empty graph with entry=%d, hasEntry=%t", ErrInvalidGraph, g.entry, g.hasEntry)
		}
		if err := validateOffsets(ctx, g.level0Offsets, 0); err != nil {
			return err
		}
		if err := validateOffsets(ctx, g.upperNodeOffsets, 0); err != nil {
			return err
		}
		if err := validateOffsets(ctx, g.upperLinkOffsets, 0); err != nil {
			return err
		}
		return ctx.Err()
	}
	if !g.hasEntry || uint64(g.entry) >= uint64(nodes) {
		return fmt.Errorf("%w: entry=%d, hasEntry=%t, nodes=%d", ErrInvalidGraph, g.entry, g.hasEntry, nodes)
	}

	var placements uint64
	var graphMaxLevel uint8
	for node, level := range g.levels {
		if node&0x3fff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if level > maxLevel || uint64(g.upperNodeOffsets[node]) != placements {
			return fmt.Errorf("%w: node=%d, level=%d (max %d), offset=%d, expected %d", ErrInvalidGraph, node, level, maxLevel, g.upperNodeOffsets[node], placements)
		}
		placements += uint64(level)
		if placements >= math.MaxUint32 {
			return fmt.Errorf("%w: upper placements=%d exceed offset capacity", ErrInvalidGraph, placements)
		}
		graphMaxLevel = max(graphMaxLevel, level)
	}
	if uint64(g.upperNodeOffsets[nodes]) != placements ||
		placements != uint64(len(g.upperLinkOffsets)-1) || g.levels[g.entry] != graphMaxLevel {
		return fmt.Errorf("%w: upper placements=%d, final offset=%d, link groups=%d, entry level=%d, max level=%d",
			ErrInvalidGraph, placements, g.upperNodeOffsets[nodes], len(g.upperLinkOffsets)-1, g.levels[g.entry], graphMaxLevel)
	}
	if err := validateOffsets(ctx, g.level0Offsets, len(g.level0Neighbors)); err != nil {
		return err
	}
	if err := validateOffsets(ctx, g.upperLinkOffsets, len(g.upperNeighbors)); err != nil {
		return err
	}

	marks := make([]uint64, nodes)
	var epoch uint64
	work := 0
	for node, levelCount := range g.levels {
		for level := 0; level <= int(levelCount); level++ {
			neighbors, _ := g.Neighbors(uint32(node), level)
			limit := g.build.MaxNeighbors
			if level == 0 {
				limit = g.build.LevelZeroMaxNeighbors
			}
			if neighbors.Len() > limit {
				return fmt.Errorf("%w: node=%d level=%d neighbors=%d (max %d)", ErrInvalidGraph, node, level, neighbors.Len(), limit)
			}
			epoch++
			for position := range neighbors.Len() {
				work++
				if work&0x3fff == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				neighbor := neighbors.At(position)
				switch {
				case uint64(neighbor) >= uint64(nodes):
					return fmt.Errorf("%w: node=%d level=%d neighbor=%d, nodes=%d", ErrInvalidGraph, node, level, neighbor, nodes)
				case int(neighbor) == node:
					return fmt.Errorf("%w: self-link at node=%d level=%d", ErrInvalidGraph, node, level)
				case int(g.levels[neighbor]) < level:
					return fmt.Errorf("%w: node=%d level=%d neighbor=%d has level %d", ErrInvalidGraph, node, level, neighbor, g.levels[neighbor])
				case marks[neighbor] == epoch:
					return fmt.Errorf("%w: node=%d level=%d duplicate neighbor=%d", ErrInvalidGraph, node, level, neighbor)
				}
				marks[neighbor] = epoch
			}
		}
	}

	reachable := make([]bool, nodes)
	reachable[g.entry] = true
	queue := make([]uint32, 1, nodes)
	queue[0] = g.entry
	visited := 0
	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		visited++
		if visited&0x3fff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		neighbors, _ := g.Neighbors(node, 0)
		for position := range neighbors.Len() {
			work++
			if work&0x3fff == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			neighbor := neighbors.At(position)
			if !reachable[neighbor] {
				reachable[neighbor] = true
				queue = append(queue, neighbor)
			}
		}
	}
	if visited != nodes {
		return fmt.Errorf("%w: entry %d reaches %d of %d nodes", ErrInvalidGraph, g.entry, visited, nodes)
	}
	return ctx.Err()
}

func validateOffsets(ctx context.Context, offsets []uint32, values int) error {
	if len(offsets) == 0 || offsets[0] != 0 || uint64(offsets[len(offsets)-1]) != uint64(values) {
		return fmt.Errorf("%w: offsets must span [0,%d]", ErrInvalidGraph, values)
	}
	for i := 1; i < len(offsets); i++ {
		if i&0x3fff == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if offsets[i] < offsets[i-1] || uint64(offsets[i]) > uint64(values) {
			return fmt.Errorf("%w: offset[%d]=%d outside [%d,%d]", ErrInvalidGraph, i, offsets[i], offsets[i-1], values)
		}
	}
	return ctx.Err()
}

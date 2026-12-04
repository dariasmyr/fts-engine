package hnsw

import (
	"context"
	"io"
	"weak"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw/internal/graphcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/hnswgraph"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

// Index is an immutable HNSW graph paired with its authoritative vector store.
type Index struct {
	graph          *hnswgraph.Graph
	vectors        *store.Dense
	searchDefaults SearchConfig
	workspacePool  *searchWorkspacePool
}

// Identity identifies the immutable topology and its actual row storage. It
// remains comparable after GC without retaining either allocation.
type Identity struct {
	graph weak.Pointer[hnswgraph.Graph]
	rows  store.Identity
}

func (i *Index) Identity() Identity {
	if i == nil {
		return Identity{}
	}
	return Identity{weak.Make(i.graph), i.vectors.Identity()}
}

func newIndex(graph *hnswgraph.Graph, vectors *store.Dense, config Config) (*Index, error) {
	if graph == nil || vectors == nil || vectors.Len() != graph.Len() || vectors.Spec() != graph.Spec() {
		return nil, ErrInvalidSource
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Index{
		graph:          graph,
		vectors:        vectors,
		searchDefaults: config.Search,
		workspacePool:  newSearchWorkspacePool(),
	}, nil
}

// Stats returns allocation-free graph metadata.
func (i *Index) Stats() Stats {
	if i == nil {
		return Stats{}
	}
	return statsFromGraph(i.graph)
}

// BuildInfo returns the graph construction identity and parameters.
func (i *Index) BuildInfo() BuildInfo {
	if i == nil {
		return BuildInfo{}
	}
	return buildInfoFromInternal(i.graph.BuildInfo())
}

// Vectors returns the immutable in-memory vector store retained by the index.
func (i *Index) Vectors() *store.Dense {
	if i == nil {
		return nil
	}
	return i.vectors
}

func (i *Index) Search(ctx context.Context, query []float32, k int, config QueryConfig) (SearchResult, error) {
	return search(ctx, i, query, nil, k, config)
}

func (i *Index) PrepareQuery(query []float32) (vector.Value, error) {
	if i == nil {
		return vector.Value{}, errInvalidGraph
	}
	return i.vectors.Spec().Prepare(query)
}

func (i *Index) SearchValue(ctx context.Context, query vector.Value, k int, config QueryConfig) (SearchResult, error) {
	return search(ctx, i, nil, &query, k, config)
}

func (i *Index) Len() int {
	if i == nil {
		return 0
	}
	return i.graph.Len()
}

func (i *Index) Dimensions() int {
	if i == nil {
		return 0
	}
	return i.vectors.Spec().Dimensions()
}

func (i *Index) Metric() vector.Metric {
	if i == nil {
		return 0
	}
	return i.vectors.Spec().Metric()
}

func (i *Index) Normalization() vector.Normalization {
	if i == nil {
		return 0
	}
	return i.vectors.Spec().Normalization()
}

// Diagnostics returns aggregate topology and storage information without
// exposing the packed graph representation.
func (i *Index) Diagnostics() Diagnostics {
	if i == nil || i.graph == nil || i.vectors == nil {
		return Diagnostics{MaxLevel: -1}
	}
	graph := i.graph
	levels := graph.Levels()
	level0Offsets := graph.Level0Offsets()
	level0Links := graph.Level0Neighbors()
	upperNodeOffsets := graph.UpperNodeOffsets()
	upperLinkOffsets := graph.UpperLinkOffsets()
	upperLinks := graph.UpperNeighbors()

	diagnostics := Diagnostics{
		Build:    buildInfoFromInternal(graph.BuildInfo()),
		Graph:    statsFromGraph(graph),
		MaxLevel: -1,
	}
	entry, hasEntry := graph.Entry()
	if levels.Len() > 0 {
		diagnostics.MaxLevel = int(levels.At(int(entry)))
		diagnostics.LevelNodeCounts = make([]int, diagnostics.MaxLevel+1)
		diagnostics.LevelLinkCounts = make([]int, diagnostics.MaxLevel+1)
	}
	for node := range levels.Len() {
		maxLevel := levels.At(node)
		diagnostics.LevelPlacements += int(maxLevel)
		for level := 0; level <= int(maxLevel); level++ {
			diagnostics.LevelNodeCounts[level]++
			if level == 0 {
				degree := int(level0Offsets.At(node+1) - level0Offsets.At(node))
				diagnostics.LevelLinkCounts[level] += degree
				if degree == 0 {
					diagnostics.ZeroDegreeNodes++
				}
				continue
			}
			placement := upperNodeOffsets.At(node) + uint32(level-1)
			diagnostics.LevelLinkCounts[level] += int(
				upperLinkOffsets.At(int(placement)+1) - upperLinkOffsets.At(int(placement)),
			)
		}
	}
	if hasEntry {
		visited := make([]bool, levels.Len())
		queue := []uint32{entry}
		visited[entry] = true
		for len(queue) > 0 {
			node := queue[0]
			queue = queue[1:]
			diagnostics.ReachableNodes++
			start := level0Offsets.At(int(node))
			end := level0Offsets.At(int(node) + 1)
			for position := start; position < end; position++ {
				neighbor := level0Links.At(int(position))
				if !visited[neighbor] {
					visited[neighbor] = true
					queue = append(queue, neighbor)
				}
			}
		}
	}
	diagnostics.UnreachableNodes = levels.Len() - diagnostics.ReachableNodes
	diagnostics.VectorBytes = uint64(i.Len()) * uint64(i.Dimensions()) * 4
	diagnostics.NodeMetadataBytes = uint64(levels.Len())
	diagnostics.OffsetBytes = uint64(level0Offsets.Len()+upperNodeOffsets.Len()+upperLinkOffsets.Len()) * 4
	diagnostics.LinkBytes = uint64(level0Links.Len()+upperLinks.Len()) * 4
	return diagnostics
}

// WriteGraph writes the index graph in the stable HNSW graph format.
func (i *Index) WriteGraph(
	ctx context.Context,
	writer io.Writer,
	vectors FileRef,
) (GraphMetadata, error) {
	if ctx == nil {
		return GraphMetadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return GraphMetadata{}, err
	}
	if i == nil || writer == nil || !vectors.Valid() {
		return GraphMetadata{}, ErrCorruptGraph
	}
	metadata, err := graphcodec.Write(
		contextWriter{ctx: ctx, writer: writer},
		i.graph,
		vectors,
	)
	return GraphMetadata{FileRef: metadata.FileRef, CRC32: metadata.CRC32}, err
}

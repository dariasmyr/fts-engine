package hnsw

import (
	"context"
	"weak"

	"github.com/dariasmyr/fts-engine/v2/internal/hnswgraph"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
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

package hnsw

import (
	"context"
	"sync/atomic"

	"github.com/dariasmyr/fts-engine/v2/internal/hnswgraph"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

// Index is an immutable HNSW graph paired with its authoritative vector matrix.
// An Index must not be copied after first use.
type Index struct {
	graph          *hnswgraph.Graph
	matrix         *matrix.Matrix
	searchDefaults SearchConfig
	workspacePool  *searchWorkspacePool
	decodedGraph   graphFileIdentity
	encodedGraph   atomic.Pointer[graphFileIdentity]
}

func newIndex(graph *hnswgraph.Graph, matrix *matrix.Matrix, config Config) (*Index, error) {
	if graph == nil || matrix == nil || matrix.Len() != graph.Len() || matrix.Spec() != graph.Spec() {
		return nil, ErrInvalidSource
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	return &Index{
		graph:          graph,
		matrix:         matrix,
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

// Matrix returns the immutable in-memory vector matrix retained by the index.
func (i *Index) Matrix() *matrix.Matrix {
	if i == nil {
		return nil
	}
	return i.matrix
}

func (i *Index) Search(ctx context.Context, query []float32, k int, config QueryConfig) (SearchResult, error) {
	return search(ctx, i, query, nil, k, config)
}

func (i *Index) PrepareQuery(query []float32) (vector.Value, error) {
	if i == nil {
		return vector.Value{}, errInvalidGraph
	}
	return i.matrix.Spec().Prepare(query)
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
	return i.matrix.Spec().Dimensions()
}

func (i *Index) Metric() vector.Metric {
	if i == nil {
		return 0
	}
	return i.matrix.Spec().Metric()
}

func (i *Index) Normalization() vector.Normalization {
	if i == nil {
		return 0
	}
	return i.matrix.Spec().Normalization()
}

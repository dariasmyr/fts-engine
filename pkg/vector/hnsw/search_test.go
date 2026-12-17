package hnsw

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/hnswgraph"
)

func TestSearchInt8Matrix(t *testing.T) {
	rows := [][]float32{{1, 0}, {0, 1}, {-1, 0}, {0, -1}}
	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	matrix, err := vector.NewMatrix(spec, rows, vector.Int8)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := Build(t.Context(), matrix, Config{
		Build:  BuildConfig{MaxNeighbors: 4, EfConstruction: 16, Seed: 1},
		Search: SearchConfig{EfSearch: 4, VisitLimit: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := idx.Diagnostics().VectorBytes; got != 24 {
		t.Fatalf("codes and inverse norms: got %d bytes, want 24", got)
	}
	for ordinal, row := range rows {
		result, err := idx.Search(t.Context(), row, 1, QueryConfig{})
		if err != nil || len(result.Hits) != 1 || result.Hits[0].Ordinal != vector.Ordinal(ordinal) {
			t.Fatalf("query %d: hits %v, error %v", ordinal, result.Hits, err)
		}
	}
}

func TestResolveSearchRequestAppliesDefaultsOverridesAndBounds(t *testing.T) {
	t.Parallel()

	defaults := SearchConfig{EfSearch: 8, VisitLimit: 9}
	tests := []struct {
		name             string
		count            int
		k                int
		config           QueryConfig
		wantConfiguredEf int
		wantAppliedEf    int
		wantVisit        int
	}{
		{name: "defaults", count: 10, k: 3, wantConfiguredEf: 8, wantAppliedEf: 8, wantVisit: 9},
		{name: "request overrides", count: 10, k: 2, config: QueryConfig{EfSearch: 5, VisitLimit: 6}, wantConfiguredEf: 5, wantAppliedEf: 5, wantVisit: 6},
		{name: "k raises ef", count: 10, k: 7, config: QueryConfig{EfSearch: 2}, wantConfiguredEf: 2, wantAppliedEf: 7, wantVisit: 9},
		{name: "vector count caps execution budget", count: 4, k: 2, config: QueryConfig{EfSearch: 20, VisitLimit: 20}, wantConfiguredEf: 20, wantAppliedEf: 4, wantVisit: 4},
		{name: "empty index applies zero", count: 0, k: 2, config: QueryConfig{EfSearch: 20}, wantConfiguredEf: 20, wantAppliedEf: 0, wantVisit: 9},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := resolveSearchRequest(defaults, tt.count, tt.k, tt.config)
			if err != nil {
				t.Fatal(err)
			}
			if got.configuredEfSearch != tt.wantConfiguredEf || got.appliedEfSearch != tt.wantAppliedEf || got.visitLimit != tt.wantVisit {
				t.Fatalf("request budgets = configured ef:%d applied ef:%d visit:%d, want %d/%d/%d", got.configuredEfSearch, got.appliedEfSearch, got.visitLimit, tt.wantConfiguredEf, tt.wantAppliedEf, tt.wantVisit)
			}
		})
	}
}

func TestSearchReportsVisitLimit(t *testing.T) {
	t.Parallel()

	index := newCompleteTestIndex(t, [][]float32{{1, 10}, {1, 3}, {1, 2}, {1, 1}})
	result, err := index.Search(context.Background(), []float32{1, 0}, 1, QueryConfig{EfSearch: 4, VisitLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Incomplete || result.Stats.Termination != TerminationVisitLimit {
		t.Fatalf("termination = %q, incomplete = %t", result.Stats.Termination, result.Incomplete)
	}
	if s := result.Stats; s.ExpandedNodes != 1 || s.Level0ExpandedNodes != 1 || s.UpperExpandedNodes != 0 {
		t.Fatalf("level-zero visit limit: %+v", s)
	}
	if result.Stats.VisitedNodes != 1 || result.Stats.DistanceComputations != 1 {
		t.Fatalf("stats = %+v, want one visited node and distance computation", result.Stats)
	}
}

func TestSearchReportsBothExpansionPhases(t *testing.T) {
	values := make([][]float32, 64)
	for i := range values {
		values[i] = []float32{1, float32(i)}
	}
	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	vectors, err := vector.NewFloat32Matrix(spec, values)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := Build(t.Context(), vectors, Config{
		Build:  BuildConfig{MaxNeighbors: 4, EfConstruction: 16, Seed: 1},
		Search: SearchConfig{EfSearch: 8, VisitLimit: 64},
	})
	if err != nil {
		t.Fatal(err)
	}
	r, err := idx.Search(t.Context(), []float32{1, 3}, 1, QueryConfig{VisitLimit: 64, EfSearch: 8})
	if err != nil {
		t.Fatal(err)
	}
	s := r.Stats
	if s.UpperExpandedNodes == 0 || s.Level0ExpandedNodes == 0 || s.ExpandedNodes != s.UpperExpandedNodes+s.Level0ExpandedNodes {
		t.Fatalf("multi-level expansion counts: %+v", s)
	}
}

func TestSearchKeepsScoredBatchPrefixAtVisitLimit(t *testing.T) {
	t.Parallel()

	index := newCompleteTestIndex(t, [][]float32{{1, 10}, {1, 3}, {1, 2}, {1, 1}})
	result, err := index.Search(context.Background(), []float32{1, 0}, 1, QueryConfig{EfSearch: 4, VisitLimit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Incomplete || result.Stats.Termination != TerminationVisitLimit {
		t.Fatalf("termination = %q, incomplete = %t", result.Stats.Termination, result.Incomplete)
	}
	if result.Stats.VisitedNodes != 2 || result.Stats.DistanceComputations != 2 {
		t.Fatalf("stats = %+v, want two visited nodes and distance computations", result.Stats)
	}
	if len(result.Hits) != 1 || result.Hits[0].Ordinal != 1 {
		t.Fatalf("hits = %+v, want scored prefix ordinal 1", result.Hits)
	}
}

func TestSearchEfSearchWidensBeam(t *testing.T) {
	t.Parallel()

	index := newLinkedTestIndex(
		t,
		[][]float32{{1, 10}, {1, 1}, {1, 5}, {1, 0}},
		[][]nodeOrdinal{{1, 2}, {0}, {0, 3}, {2}},
	)
	narrow, err := index.Search(context.Background(), []float32{1, 0}, 1, QueryConfig{EfSearch: 1, VisitLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	wide, err := index.Search(context.Background(), []float32{1, 0}, 1, QueryConfig{EfSearch: 2, VisitLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	if len(narrow.Hits) != 1 || narrow.Hits[0].Ordinal != 1 {
		t.Fatalf("efSearch=1 hits = %+v, want local minimum ordinal 1", narrow.Hits)
	}
	if len(wide.Hits) != 1 || wide.Hits[0].Ordinal != 3 {
		t.Fatalf("efSearch=2 hits = %+v, want global minimum ordinal 3", wide.Hits)
	}
	if wide.Stats.VisitedNodes <= narrow.Stats.VisitedNodes {
		t.Fatalf("visited nodes = narrow:%d wide:%d, want wider beam to visit more", narrow.Stats.VisitedNodes, wide.Stats.VisitedNodes)
	}
}

func TestSearchUsesRejectedNodesForFilteredNavigation(t *testing.T) {
	t.Parallel()

	index := newCompleteTestIndex(t, [][]float32{{1, 10}, {1, 3}, {1, 2}, {1, 1}})
	filter, err := ordinalset.New(4, vector.Ordinal(3))
	if err != nil {
		t.Fatal(err)
	}
	result, err := index.Search(
		context.Background(),
		[]float32{1, 0},
		1,
		QueryConfig{EfSearch: 4, VisitLimit: 4, ResultFilter: filter},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].Ordinal != 3 {
		t.Fatalf("filtered hits = %+v, want ordinal 3", result.Hits)
	}
	if result.Stats.RejectedNodes == 0 {
		t.Fatalf("stats = %+v, want rejected navigation nodes", result.Stats)
	}

	wrongSize, err := ordinalset.New(3, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = index.Search(context.Background(), []float32{1, 0}, 1, QueryConfig{ResultFilter: wrongSize})
	if !errors.Is(err, ErrFilterSizeMismatch) {
		t.Fatalf("filter size error = %v, want ErrFilterSizeMismatch", err)
	}
}

func TestSearchAndSearchVectorAgree(t *testing.T) {
	t.Parallel()

	index := newCompleteTestIndex(t, [][]float32{{1, -2}, {1, -1}, {1, 1}, {1, 2}})
	query := []float32{1, 0.25}
	value, err := index.PrepareQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := index.Search(context.Background(), query, 3, QueryConfig{EfSearch: 4, VisitLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	ready, err := index.SearchVector(context.Background(), value, 3, QueryConfig{EfSearch: 4, VisitLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ready, raw) {
		t.Fatalf("SearchVector() = %+v, Search() = %+v", ready, raw)
	}
}

func TestSearchMemoryFastPathIsConcurrentSafe(t *testing.T) {
	const (
		workers    = 8
		iterations = 20
	)
	index := newCompleteTestIndex(t, [][]float32{{1, -3}, {1, -2}, {1, -1}, {1, 0}, {1, 1}, {1, 2}, {1, 3}})
	query := []float32{1, 0.25}
	value, err := index.PrepareQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	want, err := index.SearchVector(t.Context(), value, 4, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for worker := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iteration := range iterations {
				var got SearchResult
				var searchErr error
				if (worker+iteration)%2 == 0 {
					got, searchErr = index.Search(t.Context(), query, 4, QueryConfig{})
				} else {
					got, searchErr = index.SearchVector(t.Context(), value, 4, QueryConfig{})
				}
				if searchErr != nil {
					errCh <- searchErr
					return
				}
				if !reflect.DeepEqual(got, want) {
					errCh <- errors.New("concurrent search result differs from baseline")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestSearchOrdersEqualDistancesByOrdinal(t *testing.T) {
	t.Parallel()

	index := newCompleteTestIndex(t, [][]float32{{0, -1}, {0, 1}, {0, -1}, {0, 1}})
	result, err := index.Search(context.Background(), []float32{1, 0}, 4, QueryConfig{EfSearch: 4, VisitLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	for ordinal, hit := range result.Hits {
		if hit.Ordinal != vector.Ordinal(ordinal) || hit.Distance != 1 {
			t.Fatalf("hit %d = %+v, want ordinal %d at distance 1", ordinal, hit, ordinal)
		}
	}
}

func newCompleteTestIndex(t *testing.T, values [][]float32) *Index {
	t.Helper()

	links := make([][]nodeOrdinal, len(values))
	for node := range values {
		links[node] = make([]nodeOrdinal, 0, len(values)-1)
		for neighbor := range values {
			if neighbor != node {
				links[node] = append(links[node], nodeOrdinal(neighbor))
			}
		}
	}
	return newLinkedTestIndex(t, values, links)
}

func newLinkedTestIndex(t *testing.T, values [][]float32, links [][]nodeOrdinal) *Index {
	t.Helper()
	if len(links) != len(values) {
		t.Fatalf("link rows = %d, vector rows = %d", len(links), len(values))
	}

	spec, err := vector.NewSpec(2)
	if err != nil {
		t.Fatal(err)
	}
	store, err := vector.NewFloat32Matrix(spec, values)
	if err != nil {
		t.Fatal(err)
	}
	nodes := len(values)
	offsets := make([]uint32, nodes+1)
	neighbors := []nodeOrdinal{}
	for node, nodeLinks := range links {
		offsets[node] = uint32(len(neighbors))
		neighbors = append(neighbors, nodeLinks...)
	}
	offsets[nodes] = uint32(len(neighbors))
	config := Config{
		Build:  BuildConfig{MaxNeighbors: max(2, nodes), EfConstruction: max(2, nodes), Seed: 1},
		Search: SearchConfig{EfSearch: max(1, nodes), VisitLimit: max(1, nodes)},
	}
	graph, err := hnswgraph.New(
		t.Context(),
		spec,
		config.Build.info(),
		0,
		nodes > 0,
		make([]uint8, nodes),
		offsets,
		neighbors,
		make([]uint32, nodes+1),
		[]uint32{0},
		[]uint32{},
	)
	if err != nil {
		t.Fatal(err)
	}
	index, err := newIndex(graph, store, config)
	if err != nil {
		t.Fatal(err)
	}
	return index
}

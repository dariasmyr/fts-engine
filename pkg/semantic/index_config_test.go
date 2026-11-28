package semantic

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestIndexConfigNormalizeForNewProducesCanonicalFrozenPolicy(t *testing.T) {
	input := IndexConfig{
		Dimensions: 3,
		Metric:     vector.MetricL2Squared,
		Operational: OperationalLimits{
			Capacity:  CapacityLimits{MaxLiveVectors: 100},
			Ingestion: IngestionLimits{MaxChunksPerDocument: 7},
			Search: SearchLimits{
				MaxResults:         5,
				MaxCandidateChunks: 20,
				MaxChunksPerResult: 3,
			},
		},
	}
	if err := input.ValidateCanonical(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("non-canonical ValidateCanonical() error = %v, want ErrInvalidConfig", err)
	}

	got, err := input.NormalizeForNew()
	if err != nil {
		t.Fatalf("NormalizeForNew() error = %v", err)
	}
	if err := got.ValidateCanonical(); err != nil {
		t.Fatalf("normalized ValidateCanonical() error = %v", err)
	}

	want := input
	want.Build.MaxNeighbors = 16
	want.Build.EfConstruction = 64
	want.Operational.Capacity.MaxStaleVectors = 100
	want.Operational.Capacity.MaxSegments = defaultMaxSegments
	want.Operational.Search.MaxQueryChunks = 7
	want.Operational.Search.MaxEfSearch = 20
	want.Operational.Search.MaxVisitLimit = 100
	want.Operational.SearchDefaults.EfSearch = 20
	want.Operational.SearchDefaults.VisitLimit = 100
	if got != want {
		t.Fatalf("NormalizeForNew() = %+v, want %+v", got, want)
	}
	if input.Build.MaxNeighbors != 0 || input.Operational.Capacity.MaxStaleVectors != 0 {
		t.Fatalf("NormalizeForNew() mutated input: %+v", input)
	}

	index, err := NewIndex(input)
	if err != nil {
		t.Fatalf("NewIndex() error = %v", err)
	}
	if index.Config() != want {
		t.Fatalf("Index.Config() = %+v, want %+v", index.Config(), want)
	}
	if index.View().searchLimits != want.Operational.Search ||
		index.View().searchConfig != want.Operational.SearchDefaults {
		t.Fatalf(
			"IndexView policy = %+v, %+v; want %+v, %+v",
			index.View().searchLimits,
			index.View().searchConfig,
			want.Operational.Search,
			want.Operational.SearchDefaults,
		)
	}
	state, err := index.ExportState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Restore(context.Background(), *state)
	if err != nil {
		t.Fatal(err)
	}
	if restored.Config() != want || restored.View().searchLimits != want.Operational.Search ||
		restored.View().searchConfig != want.Operational.SearchDefaults {
		t.Fatalf("restored policy differs from new index: config=%+v view=%+v", restored.Config(), restored.View())
	}
}

func TestIndexEnforcesCanonicalOperationalLimits(t *testing.T) {
	config := testCanonicalIndexConfig()
	config.Dimensions = 2
	config.Operational.Capacity.MaxLiveVectors = 4
	config.Operational.Ingestion.MaxChunksPerDocument = 2
	config.Operational.Search = SearchLimits{
		MaxResults:         2,
		MaxCandidateChunks: 4,
		MaxChunksPerResult: 1,
		MaxQueryChunks:     2,
		MaxEfSearch:        4,
		MaxVisitLimit:      4,
	}
	config.Operational.SearchDefaults.EfSearch = 2
	config.Operational.SearchDefaults.VisitLimit = 4
	index, err := NewIndex(config)
	if err != nil {
		t.Fatal(err)
	}

	threeChunks := []ChunkEmbedding{
		testChunk("too-many", "1", 1, 0),
		testChunk("too-many", "2", 2, 0),
		testChunk("too-many", "3", 3, 0),
	}
	if err := index.AddDocument(context.Background(), "too-many", threeChunks); !errors.Is(err, ErrInvalidBatch) {
		t.Fatalf("AddDocument() ingestion error = %v, want ErrInvalidBatch", err)
	}
	addTestDocument(t, index, "a", testChunk("a", "1", 1, 0), testChunk("a", "2", 2, 0))
	addTestDocument(t, index, "b", testChunk("b", "1", 3, 0), testChunk("b", "2", 4, 0))
	if err := index.AddDocument(context.Background(), "over-capacity", []ChunkEmbedding{
		testChunk("over-capacity", "1", 5, 0),
	}); !errors.Is(err, ErrCapacityExceeded) {
		t.Fatalf("AddDocument() capacity error = %v, want ErrCapacityExceeded", err)
	}
	mustCommit(t, index)

	query := testChunk("query", "1", 1, 0)
	if _, err := index.Search(context.Background(), []ChunkEmbedding{query}, 3, QueryConfig{}); !errors.Is(err, ErrInvalidQueryConfig) {
		t.Fatalf("Search() result limit error = %v, want ErrInvalidQueryConfig", err)
	}
	if _, err := index.Search(context.Background(), []ChunkEmbedding{query, query, query}, 1, QueryConfig{}); !errors.Is(err, ErrInvalidQuery) {
		t.Fatalf("Search() query chunk limit error = %v, want ErrInvalidQuery", err)
	}
	for name, queryConfig := range map[string]QueryConfig{
		"candidate chunks": {CandidateChunks: 5},
		"ef search":        {EfSearch: 5},
		"visit limit":      {VisitLimit: 5},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := index.Search(context.Background(), []ChunkEmbedding{query}, 1, queryConfig); !errors.Is(err, ErrInvalidQueryConfig) {
				t.Fatalf("Search() error = %v, want ErrInvalidQueryConfig", err)
			}
		})
	}
}

func TestIndexConfigValidateCanonicalOwnsRuntimeInvariants(t *testing.T) {
	canonical, err := testCanonicalIndexConfig().NormalizeForNew()
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		mutate func(*IndexConfig)
	}{
		{name: "zero live capacity", mutate: func(c *IndexConfig) { c.Operational.Capacity.MaxLiveVectors = 0 }},
		{name: "zero stale capacity", mutate: func(c *IndexConfig) { c.Operational.Capacity.MaxStaleVectors = 0 }},
		{name: "zero segment capacity", mutate: func(c *IndexConfig) { c.Operational.Capacity.MaxSegments = 0 }},
		{name: "zero ingestion limit", mutate: func(c *IndexConfig) { c.Operational.Ingestion.MaxChunksPerDocument = 0 }},
		{name: "results exceed candidates", mutate: func(c *IndexConfig) { c.Operational.Search.MaxResults = c.Operational.Search.MaxCandidateChunks + 1 }},
		{name: "candidates exceed capacity", mutate: func(c *IndexConfig) {
			c.Operational.Search.MaxCandidateChunks = c.Operational.Capacity.MaxLiveVectors + 1
		}},
		{name: "result chunks exceed ingestion", mutate: func(c *IndexConfig) {
			c.Operational.Search.MaxChunksPerResult = c.Operational.Ingestion.MaxChunksPerDocument + 1
		}},
		{name: "zero query chunks", mutate: func(c *IndexConfig) { c.Operational.Search.MaxQueryChunks = 0 }},
		{name: "ef ceiling below required candidates", mutate: func(c *IndexConfig) { c.Operational.Search.MaxEfSearch = defaultCandidateChunks - 1 }},
		{name: "default ef exceeds ceiling", mutate: func(c *IndexConfig) { c.Operational.SearchDefaults.EfSearch = c.Operational.Search.MaxEfSearch + 1 }},
		{name: "default visits exceed ceiling", mutate: func(c *IndexConfig) { c.Operational.SearchDefaults.VisitLimit = c.Operational.Search.MaxVisitLimit + 1 }},
		{name: "uint32 wire width exceeded", mutate: func(c *IndexConfig) {
			c.Operational.Capacity.MaxLiveVectors = int(uint64(math.MaxUint32) + 1)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := canonical
			tt.mutate(&config)
			if err := config.ValidateCanonical(); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("ValidateCanonical() error = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestRestoreRejectsNonCanonicalConfigBeforeSegmentData(t *testing.T) {
	index := newTestIndex(t)
	addTestDocument(t, index, "doc", testChunk("doc", "chunk", 1, 0))
	mustCommit(t, index)
	state, err := index.ExportState(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		mutate func(*IndexConfig)
	}{
		{name: "stale vectors default", mutate: func(c *IndexConfig) { c.Operational.Capacity.MaxStaleVectors = 0 }},
		{name: "segments default", mutate: func(c *IndexConfig) { c.Operational.Capacity.MaxSegments = 0 }},
		{name: "build neighbors default", mutate: func(c *IndexConfig) { c.Build.MaxNeighbors = 0 }},
		{name: "build ef default", mutate: func(c *IndexConfig) { c.Build.EfConstruction = 0 }},
		{name: "query chunks default", mutate: func(c *IndexConfig) { c.Operational.Search.MaxQueryChunks = 0 }},
		{name: "search ef default", mutate: func(c *IndexConfig) { c.Operational.Search.MaxEfSearch = 0 }},
		{name: "visit ceiling default", mutate: func(c *IndexConfig) { c.Operational.Search.MaxVisitLimit = 0 }},
		{name: "default ef", mutate: func(c *IndexConfig) { c.Operational.SearchDefaults.EfSearch = 0 }},
		{name: "default visits", mutate: func(c *IndexConfig) { c.Operational.SearchDefaults.VisitLimit = 0 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			candidate := cloneTestState(*state)
			tt.mutate(&candidate.Config)
			candidate.Segments[0].Index = nil
			if _, err := Restore(context.Background(), candidate); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Restore() error = %v, want ErrInvalidConfig before segment validation", err)
			}
		})
	}
}

func testCanonicalIndexConfig() IndexConfig {
	return IndexConfig{
		Dimensions: 8,
		Metric:     vector.MetricL2Squared,
		Operational: OperationalLimits{
			Capacity:  CapacityLimits{MaxLiveVectors: 128},
			Ingestion: IngestionLimits{MaxChunksPerDocument: 8},
			Search: SearchLimits{
				MaxResults:         10,
				MaxCandidateChunks: 64,
				MaxChunksPerResult: 4,
			},
		},
	}
}

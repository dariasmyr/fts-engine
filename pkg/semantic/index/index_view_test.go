package index

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestReplacingViewHandleCannotReplaceCommittedIndex(t *testing.T) {
	idx := compactionTestIndex(t, 2)
	other := compactionTestIndex(t, 1)
	handle := idx.View()
	*handle = *other.View()
	assertDocumentIDs(t, idx, []document.ID{"doc-00", "doc-01"})
	assertNearestDocument(t, idx, []float32{1, 1}, "doc-01")
}

func TestIndexDocumentIDsReturnsCommittedDocuments(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	assertDocumentIDs(t, index, nil)

	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1), testChunk("doc-a", "a-2", 1, 1))
	addTestDocument(t, index, "doc-b", testChunk("doc-b", "b-1", 2, 1))
	assertDocumentIDs(t, index, nil)
	mustCommit(t, index)
	assertDocumentIDs(t, index, []document.ID{"doc-a", "doc-b"})

	replaceTestDocument(t, index, "doc-a", testChunk("doc-a", "a-3", 3, 1))
	assertDocumentIDs(t, index, []document.ID{"doc-a", "doc-b"})
	mustCommit(t, index)
	assertDocumentIDs(t, index, []document.ID{"doc-a", "doc-b"})

	if err := index.DeleteDocument(t.Context(), "doc-b"); err != nil {
		t.Fatal(err)
	}
	assertDocumentIDs(t, index, []document.ID{"doc-a", "doc-b"})
	mustCommit(t, index)
	assertDocumentIDs(t, index, []document.ID{"doc-a"})

	addTestDocument(t, index, "doc-c", testChunk("doc-c", "c-1", 4, 1))
	mustCommit(t, index)
	assertDocumentIDs(t, index, []document.ID{"doc-a", "doc-c"})
	if _, err := index.Compact(t.Context(), CompactOptions{}); err != nil {
		t.Fatal(err)
	}
	assertDocumentIDs(t, index, []document.ID{"doc-a", "doc-c"})

	ids, err := index.DocumentIDs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ids[0] = "mutated"
	assertDocumentIDs(t, index, []document.ID{"doc-a", "doc-c"})
}

func TestIndexDocumentIDsContext(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	if _, err := index.DocumentIDs(nil); !errors.Is(err, vector.ErrNilContext) {
		t.Fatalf("DocumentIDs(nil) error = %v, want vector.ErrNilContext", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := index.DocumentIDs(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("DocumentIDs(canceled) error = %v, want context.Canceled", err)
	}
}

func TestIndexDocumentIDsUsesImmutableViewDuringCommit(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	mustCommit(t, index)
	oldView := index.View()
	addTestDocument(t, index, "doc-b", testChunk("doc-b", "b-1", 1, 1))

	done := make(chan error, 1)
	go func() {
		done <- index.Commit(t.Context())
	}()
	for {
		ids, err := index.DocumentIDs(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(ids)
		if !slices.Equal(ids, []document.ID{"doc-a"}) && !slices.Equal(ids, []document.ID{"doc-a", "doc-b"}) {
			t.Fatalf("DocumentIDs() during Commit = %v", ids)
		}
		if _, err := index.Search(t.Context(), [][]float32{{0, 1}}, 1, QueryConfig{}); err != nil {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			oldIDs, err := oldView.DocumentIDs(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(oldIDs, []document.ID{"doc-a"}) {
				t.Fatalf("old view DocumentIDs() = %v, want [doc-a]", oldIDs)
			}
			assertDocumentIDs(t, index, []document.ID{"doc-a", "doc-b"})
			return
		default:
		}
	}
}

func assertDocumentIDs(t *testing.T, index Index, want []document.ID) {
	t.Helper()

	got, err := index.DocumentIDs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	want = slices.Clone(want)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("DocumentIDs() = %v, want %v", got, want)
	}
}

func TestIndexViewRejectsSearchOverridesAboveConfiguredMaximum(t *testing.T) {
	index := newTestIndex(t)
	tests := []struct {
		name    string
		options QueryConfig
	}{
		{name: "candidate chunks", options: QueryConfig{CandidateChunks: 17}},
		{name: "ef search", options: QueryConfig{EfSearch: 17}},
		{name: "visit limit", options: QueryConfig{VisitLimit: 33}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := index.Search(
				t.Context(),
				[][]float32{{1, 1}},
				1,
				test.options,
			)
			if !errors.Is(err, ErrInvalidQueryConfig) {
				t.Fatalf("Search() error = %v, want ErrInvalidQueryConfig", err)
			}
		})
	}
}

func TestIndexViewRejectsRequiredEfSearchAboveConfiguredMaximum(t *testing.T) {
	t.Parallel()

	index, err := New(Config{
		Dimensions: 2,

		Build: hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 1},
		Operational: OperationalLimits{
			Capacity:       CapacityLimits{MaxLiveVectors: 32, MaxStaleVectors: 32, MaxSegments: 8},
			Ingestion:      IngestionLimits{MaxChunksPerDocument: 4},
			Search:         SearchLimits{MaxResults: 4, MaxCandidateChunks: 30, MaxChunksPerResult: 2, MaxEfSearch: 20},
			SearchDefaults: hnsw.SearchConfig{EfSearch: 8, VisitLimit: 32},
		},
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	_, err = index.Search(
		t.Context(),
		[][]float32{{1, 1}},
		1,
		QueryConfig{CandidateChunks: 21, EfSearch: 8},
	)
	if !errors.Is(err, ErrInvalidQueryConfig) {
		t.Fatalf("Search() error = %v, want ErrInvalidQueryConfig", err)
	}
}

func TestIndexViewVisitBudgetIsSharedAcrossSegments(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	mustCommit(t, index)
	addTestDocument(t, index, "doc-b", testChunk("doc-b", "b-1", 1, 1))
	mustCommit(t, index)

	tests := []struct {
		name            string
		visitLimit      int
		candidateChunks int
		wantHits        int
		wantVisited     int
		wantIncomplete  bool
		wantTermination string
	}{
		{
			name:            "one visit reaches one segment",
			visitLimit:      1,
			candidateChunks: 2,
			wantHits:        1,
			wantVisited:     1,
			wantIncomplete:  true,
			wantTermination: hnsw.TerminationVisitLimit,
		},
		{
			name:            "two visits reach both segments",
			visitLimit:      2,
			candidateChunks: 2,
			wantHits:        2,
			wantVisited:     2,
			wantIncomplete:  false,
			wantTermination: hnsw.TerminationComplete,
		},
		{
			name:            "candidate budget truncates merged hits",
			visitLimit:      2,
			candidateChunks: 1,
			wantHits:        1,
			wantVisited:     2,
			wantIncomplete:  true,
			wantTermination: "candidate_limit",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			result, err := index.Search(
				context.Background(),
				[][]float32{{0, 1}},
				2,
				QueryConfig{
					CandidateChunks: tt.candidateChunks,
					EfSearch:        2,
					VisitLimit:      tt.visitLimit,
				},
			)
			if err != nil {
				t.Fatalf("Search() error = %v", err)
			}
			if len(result.Hits) != tt.wantHits {
				t.Fatalf("Search() hit count = %d, want %d", len(result.Hits), tt.wantHits)
			}
			if result.Stats.VisitedNodes != tt.wantVisited {
				t.Fatalf("Search() visited nodes = %d, want %d", result.Stats.VisitedNodes, tt.wantVisited)
			}
			if result.HNSWSearches != tt.wantVisited {
				t.Fatalf("Search() HNSW searches = %d, want %d", result.HNSWSearches, tt.wantVisited)
			}
			if result.GroupingIncomplete != tt.wantIncomplete {
				t.Fatalf("Search() grouping incomplete = %v, want %v", result.GroupingIncomplete, tt.wantIncomplete)
			}
			if result.Stats.Termination != tt.wantTermination {
				t.Fatalf("Search() termination = %q, want %q", result.Stats.Termination, tt.wantTermination)
			}
		})
	}
}

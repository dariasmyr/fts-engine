package index

import (
	"math"
	"testing"
)

func TestCandidateMergeCapacity(t *testing.T) {
	tests := []struct {
		name                string
		maxUniqueCandidates int
		candidatesPerSearch int
		queryCount          int
		segmentCount        int
		expected            int
	}{
		{name: "single query and segment", maxUniqueCandidates: 4096, candidatesPerSearch: 16, queryCount: 1, segmentCount: 1, expected: 16},
		{name: "multiple queries and segments", maxUniqueCandidates: 4096, candidatesPerSearch: 16, queryCount: 2, segmentCount: 4, expected: 128},
		{name: "bounded by unique candidates", maxUniqueCandidates: 100, candidatesPerSearch: 16, queryCount: 2, segmentCount: 4, expected: 100},
		{name: "overflow protected", maxUniqueCandidates: math.MaxInt, candidatesPerSearch: math.MaxInt, queryCount: math.MaxInt, segmentCount: math.MaxInt, expected: math.MaxInt},
		{name: "no active segments", maxUniqueCandidates: 100, candidatesPerSearch: 16, queryCount: 1, segmentCount: 0, expected: 0},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := candidateMergeCapacity(
				test.maxUniqueCandidates,
				test.candidatesPerSearch,
				test.queryCount,
				test.segmentCount,
			)
			if got != test.expected {
				t.Fatalf("candidateMergeCapacity() = %d, want %d", got, test.expected)
			}
		})
	}
}

func TestSearchWidensForDistinctDocumentsWithinVisitLimit(t *testing.T) {
	idx := newTestIndex(t)
	addTestDocument(t, idx, "a", testChunk("a", "1", 0, 1), testChunk("a", "2", 0.1, 1))
	addTestDocument(t, idx, "b", testChunk("b", "1", 0.5, 1))
	mustCommit(t, idx)
	for _, limit := range []int{3, 6} {
		r, err := idx.Search(t.Context(), [][]float32{{0, 1}}, 2, QueryConfig{
			EfSearch: 2, VisitLimit: limit,
		})
		if err != nil {
			t.Fatal(err)
		}
		if r.Stats.VisitedNodes > limit || r.Stats.ConfiguredEfSearch != 2 {
			t.Fatalf("limit=%d: %+v", limit, r.Stats)
		}
		if limit == 3 {
			if len(r.Hits) != 1 || r.HNSWSearches != 1 || !r.GroupingIncomplete {
				t.Fatalf("exhausted budget: %+v", r)
			}
			continue
		}
		if len(r.Hits) != 2 || r.Hits[0].BestChunk.DocID != "a" || r.Hits[0].BestChunk.ID != "1" ||
			r.Hits[1].BestChunk.DocID != "b" || r.CandidateChunks != 3 || r.HNSWSearches != 2 ||
			r.Stats.AppliedEfSearch != 3 || r.GroupingIncomplete {
			t.Fatalf("widened search: %+v", r)
		}
	}
}

package fts_test

import (
	"context"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/hamt"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
)

func TestSearchBooleanMustNotExcludes(t *testing.T) {
	for _, tt := range booleanIndexCases() {
		t.Run(tt.name, func(t *testing.T) {
			svc := buildBooleanService(t, tt.newIndex(), true)
			q := &fts.BooleanQuery{Clauses: []fts.BoolClause{
				fts.MustClause(fts.TermQuery{Term: "james"}),
				fts.MustNotClause(fts.TermQuery{Term: "australia"}),
			}}

			res, err := svc.SearchQuery(context.Background(), q, fts.SearchOptions{MaxResults: 10})
			if err != nil {
				t.Fatalf("Search() error = %v", err)
			}
			got := sortedResultIDs(res)
			want := []string{"doc-a", "doc-b", "doc-d"}
			if !slices.Equal(got, want) {
				t.Fatalf("result IDs = %v, want %v", got, want)
			}
		})
	}
}

func TestSearchBooleanWandTopKMatchesFullResult(t *testing.T) {
	for _, tt := range booleanIndexCases() {
		t.Run(tt.name, func(t *testing.T) {
			svc := buildBooleanService(t, tt.newIndex(), true)
			q := &fts.BooleanQuery{Clauses: []fts.BoolClause{
				fts.ShouldClause(fts.TermQuery{Term: "james"}),
				fts.ShouldClause(fts.TermQuery{Term: "doe"}),
			}}

			full, err := svc.SearchQuery(context.Background(), q, fts.SearchOptions{MaxResults: 100})
			if err != nil {
				t.Fatalf("full Search() error = %v", err)
			}
			top, err := svc.SearchQuery(context.Background(), q, fts.SearchOptions{MaxResults: 2})
			if err != nil {
				t.Fatalf("top Search() error = %v", err)
			}
			if len(top.Results) != 2 {
				t.Fatalf("len(top.Results) = %d, want 2", len(top.Results))
			}

			wantScores := make(map[document.ID]float64, len(full.Results))
			for _, r := range full.Results {
				wantScores[r.ID] = r.Score
			}
			for _, r := range top.Results {
				if r.Score != wantScores[r.ID] {
					t.Fatalf("result %q score = %v, want %v", r.ID, r.Score, wantScores[r.ID])
				}
			}

			wantIDs := []string{string(full.Results[0].ID), string(full.Results[1].ID)}
			slices.Sort(wantIDs)
			gotIDs := sortedResultIDs(top)
			if !slices.Equal(gotIDs, wantIDs) {
				t.Fatalf("top IDs = %v, want %v", gotIDs, wantIDs)
			}
		})
	}
}

type booleanIndexCase struct {
	name     string
	newIndex func() fts.Index
}

func booleanIndexCases() []booleanIndexCase {
	return []booleanIndexCase{
		{name: "slicedradix", newIndex: func() fts.Index { return slicedradix.New() }},
		{name: "hamt", newIndex: func() fts.Index { return hamt.New() }},
	}
}

func buildBooleanService(t *testing.T, index fts.Index, scored bool) *fts.Service {
	t.Helper()
	var opts []*fts.Option
	if scored {
		opts = append(opts, fts.WithScorer(fts.BM25()))
	}
	svc := fts.New(index, fts.WordKeys, opts...)

	ctx := context.Background()
	corpus := map[string]string{
		"doc-a": "james doe gave a speech at inauguration",
		"doc-b": "banana split dessert is james tasty",
		"doc-c": "australia is a country james visited it",
		"doc-d": "mars rover exploration james likes space",
		"doc-e": "the quick brown fox jumps over lazy dogs",
		"doc-f": "doe australia meeting in moscow photo op",
	}
	ids := make([]string, 0, len(corpus))
	for id := range corpus {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if err := svc.Index(ctx, document.Document{ID: document.ID(id), Fields: map[string]document.FieldData{document.DefaultField: {Text: corpus[id]}}}); err != nil {
			t.Fatalf("Index(%q) error = %v", id, err)
		}
	}
	return svc
}

func sortedResultIDs(res *fts.SearchResult) []string {
	out := make([]string, 0, len(res.Results))
	for _, r := range res.Results {
		out = append(out, string(r.ID))
	}
	slices.Sort(out)
	return out
}

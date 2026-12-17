package fts

import (
	"cmp"
	"context"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

type ordinalBoostScorer struct{}

func (ordinalBoostScorer) Score(_ TermStats, doc DocStats, _ FieldStats) float64 {
	if doc.Ord == 1 {
		return 100
	}
	return 1
}

func scoredResultsFromHits(hits map[DocOrd]docAccum, registry *DocRegistry) []Result {
	results := make([]Result, 0, len(hits))
	for ord, h := range hits {
		id := registry.Lookup(ord)
		if id == "" {
			continue
		}
		results = append(results, Result{
			ID:            id,
			UniqueMatches: h.UniqueMatches,
			TotalMatches:  h.TotalMatches,
			Score:         h.Score,
		})
	}
	slices.SortFunc(results, func(a, b Result) int {
		if a.Score != b.Score {
			return compareFloatDescending(a.Score, b.Score)
		}
		if a.UniqueMatches != b.UniqueMatches {
			return cmp.Compare(b.UniqueMatches, a.UniqueMatches)
		}
		if a.TotalMatches != b.TotalMatches {
			return cmp.Compare(b.TotalMatches, a.TotalMatches)
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return results
}

func requireSameScoredResults(t *testing.T, got, want []Result) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("result length = %d, want %d\ngot=%+v\nwant=%+v", len(got), len(want), got, want)
	}
	for i := range want {
		if got[i].ID != want[i].ID || got[i].UniqueMatches != want[i].UniqueMatches || got[i].TotalMatches != want[i].TotalMatches || got[i].Score != want[i].Score {
			t.Fatalf("result[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestWANDFallsBackForScorerWithoutSafeUpperBound(t *testing.T) {
	svc := New(newOrdAwareMemoryIndex(), WordKeys, WithScorer(ordinalBoostScorer{}))
	ctx := context.Background()
	if err := indexDefaultDoc(ctx, svc, "doc-a", "alpha beta"); err != nil {
		t.Fatal(err)
	}
	if err := indexDefaultDoc(ctx, svc, "doc-b", "alpha"); err != nil {
		t.Fatal(err)
	}
	query := &BooleanQuery{Clauses: []BoolClause{
		ShouldClause(TermQuery{Term: "alpha"}),
		ShouldClause(TermQuery{Term: "beta"}),
	}}

	if _, used, err := svc.tryExecBooleanOrWand(ctx, nil, query, 1, queryFieldScope{}); err != nil {
		t.Fatal(err)
	} else if used {
		t.Fatal("WAND used an unsupported custom scorer")
	}
	result, err := svc.SearchQuery(ctx, query, SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Results) != 1 || result.Results[0].ID != "doc-b" {
		t.Fatalf("results = %+v, want doc-b", result.Results)
	}
}

func observeDefaultFieldLengths(svc *Service, lengths map[document.ID]uint32) {
	for id, length := range lengths {
		svc.collection.observe(document.DefaultField, svc.registry.GetOrAssign(id), length)
	}
}

func TestTryExecBooleanOrWandMatchesFullScoringCandidateLimit(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys, WithScorer(TFIDF()))
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-a", 2}, namedPosting{"doc-b", 1}, namedPosting{"doc-c", 1}, namedPosting{"doc-e", 1})
	idx.entries["beta"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1}, namedPosting{"doc-c", 2}, namedPosting{"doc-d", 1})
	idx.entries["gamma"] = refsForIDs(svc.registry, namedPosting{"doc-c", 1}, namedPosting{"doc-d", 3}, namedPosting{"doc-e", 1})
	observeDefaultFieldLengths(svc, map[document.ID]uint32{
		"doc-a": 3,
		"doc-b": 1,
		"doc-c": 4,
		"doc-d": 4,
		"doc-e": 2,
	})

	q := &BooleanQuery{Clauses: []BoolClause{
		ShouldClause(TermQuery{Term: "alpha"}),
		ShouldClause(TermQuery{Term: "beta"}),
		ShouldClause(TermQuery{Term: "gamma"}),
	}}

	wandHits, ok, err := svc.tryExecBooleanOrWand(context.Background(), nil, q, 2, queryFieldScope{})
	if err != nil {
		t.Fatalf("tryExecBooleanOrWand() error = %v", err)
	}
	if !ok {
		t.Fatal("tryExecBooleanOrWand() did not activate")
	}

	fullHits, err := svc.executeQuery(context.Background(), nil, q, 0, queryFieldScope{})
	if err != nil {
		t.Fatalf("executeQuery() error = %v", err)
	}

	got := scoredResultsFromHits(wandHits, svc.registry)
	wantAll := scoredResultsFromHits(fullHits, svc.registry)
	requireSameScoredResults(t, got, wantAll[:2])
}

func TestTryExecBooleanOrWandPreservesTieBreakers(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys, WithScorer(TFIDF()))
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"z", 1}, namedPosting{"a", 1})
	observeDefaultFieldLengths(svc, map[document.ID]uint32{"a": 1, "z": 1})

	q := &BooleanQuery{Clauses: []BoolClause{ShouldClause(TermQuery{Term: "alpha"})}}

	wandHits, ok, err := svc.tryExecBooleanOrWand(context.Background(), nil, q, 1, queryFieldScope{})
	if err != nil {
		t.Fatalf("tryExecBooleanOrWand() error = %v", err)
	}
	if !ok {
		t.Fatal("tryExecBooleanOrWand() did not activate")
	}

	fullHits, err := svc.executeQuery(context.Background(), nil, q, 0, queryFieldScope{})
	if err != nil {
		t.Fatalf("executeQuery() error = %v", err)
	}

	got := scoredResultsFromHits(wandHits, svc.registry)
	want := scoredResultsFromHits(fullHits, svc.registry)[:1]
	requireSameScoredResults(t, got, want)
}

func TestTryExecBooleanOrWandSkipsWithoutCandidateLimit(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys, WithScorer(TFIDF()))
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1})
	observeDefaultFieldLengths(svc, map[document.ID]uint32{"doc-a": 1})

	q := &BooleanQuery{Clauses: []BoolClause{ShouldClause(TermQuery{Term: "alpha"})}}
	_, ok, err := svc.tryExecBooleanOrWand(context.Background(), nil, q, 0, queryFieldScope{})
	if err != nil {
		t.Fatalf("tryExecBooleanOrWand() error = %v", err)
	}
	if ok {
		t.Fatal("tryExecBooleanOrWand() unexpectedly activated without candidateLimit")
	}
}

func TestTryExecBooleanOrWandSkipsWithoutScorer(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys)
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1})
	q := &BooleanQuery{Clauses: []BoolClause{ShouldClause(TermQuery{Term: "alpha"})}}
	_, ok, err := svc.tryExecBooleanOrWand(context.Background(), nil, q, 1, queryFieldScope{})
	if err != nil {
		t.Fatalf("tryExecBooleanOrWand() error = %v", err)
	}
	if ok {
		t.Fatal("tryExecBooleanOrWand() unexpectedly activated without scorer")
	}
}

func TestTryExecBooleanOrWandSkipsMultiExpansionClause(t *testing.T) {
	idx := newMemoryIndex()

	keyGen := func(token string) ([]string, error) {
		return []string{token, token + "-alt"}, nil
	}
	svc := New(idx, keyGen, WithScorer(TFIDF()))
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1})
	idx.entries["alpha-alt"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1})
	observeDefaultFieldLengths(svc, map[document.ID]uint32{"doc-a": 1})

	q := &BooleanQuery{Clauses: []BoolClause{ShouldClause(TermQuery{Term: "alpha"})}}
	_, ok, err := svc.tryExecBooleanOrWand(context.Background(), nil, q, 1, queryFieldScope{})
	if err != nil {
		t.Fatalf("tryExecBooleanOrWand() error = %v", err)
	}
	if ok {
		t.Fatal("tryExecBooleanOrWand() unexpectedly activated for multi-expansion clause")
	}
}

func TestTryExecBooleanOrWandSkipsCrossFieldPlan(t *testing.T) {
	title := newMemoryIndex()
	body := newMemoryIndex()
	registry := NewDocRegistry()
	title.entries["alpha"] = refsForIDs(registry, namedPosting{"doc-a", 1})
	body.entries["beta"] = refsForIDs(registry, namedPosting{"doc-b", 1})

	svc := NewMultiFieldFromIndexes(map[string]Index{
		"title": title,
		"body":  body,
	}, WordKeys, WithScorer(TFIDF()), WithDocRegistrySnapshot(registry.Snapshot()))
	svc.collection.observe("title", svc.registry.GetOrAssign("doc-a"), 1)
	svc.collection.observe("body", svc.registry.GetOrAssign("doc-b"), 1)

	q := &BooleanQuery{Clauses: []BoolClause{
		ShouldClause(TermQuery{Field: "title", Term: "alpha"}),
		ShouldClause(TermQuery{Field: "body", Term: "beta"}),
	}}
	_, ok, err := svc.tryExecBooleanOrWand(context.Background(), nil, q, 2, queryFieldScope{})
	if err != nil {
		t.Fatalf("tryExecBooleanOrWand() error = %v", err)
	}
	if ok {
		t.Fatal("tryExecBooleanOrWand() unexpectedly activated for cross-field plan")
	}
}

func TestTryExecBooleanOrWandSupportsMustNot(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys, WithScorer(TFIDF()))
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-a", 2}, namedPosting{"doc-b", 1}, namedPosting{"doc-c", 1})
	idx.entries["beta"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1}, namedPosting{"doc-c", 2})
	idx.entries["blocked"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1})
	observeDefaultFieldLengths(svc, map[document.ID]uint32{
		"doc-a": 3,
		"doc-b": 1,
		"doc-c": 3,
	})

	q := &BooleanQuery{Clauses: []BoolClause{
		ShouldClause(TermQuery{Term: "alpha"}),
		ShouldClause(TermQuery{Term: "beta"}),
		MustNotClause(TermQuery{Term: "blocked"}),
	}}

	wandHits, ok, err := svc.tryExecBooleanOrWand(context.Background(), nil, q, 2, queryFieldScope{})
	if err != nil {
		t.Fatalf("tryExecBooleanOrWand() error = %v", err)
	}
	if !ok {
		t.Fatal("tryExecBooleanOrWand() did not activate with MUST NOT")
	}

	fullHits, err := svc.executeQuery(context.Background(), nil, q, 0, queryFieldScope{})
	if err != nil {
		t.Fatalf("executeQuery() error = %v", err)
	}

	got := scoredResultsFromHits(wandHits, svc.registry)
	wantAll := scoredResultsFromHits(fullHits, svc.registry)
	requireSameScoredResults(t, got, wantAll[:2])
	for _, hit := range got {
		if hit.ID == "doc-a" {
			t.Fatalf("excluded document leaked into WAND results: %+v", got)
		}
	}
}

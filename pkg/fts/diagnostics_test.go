package fts

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

func diagnosticsContext() context.Context {
	return WithDiagnostics(context.Background())
}

func requireDiagnostics(t *testing.T, res *SearchResult) *QueryDiagnostics {
	t.Helper()
	if res == nil {
		t.Fatal("expected non-nil SearchResult")
	}
	if res.Diagnostics == nil {
		t.Fatal("expected non-nil Diagnostics")
	}
	if res.Diagnostics.Timings.Total <= 0 {
		t.Fatalf("expected Diagnostics.Timings.Total > 0, got %v", res.Diagnostics.Timings.Total)
	}
	return res.Diagnostics
}

func TestSearchDiagnosticsTermStrategy(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchQuery(diagnosticsContext(), TermQuery{Term: "james"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.LogicalQueryType != "term" {
		t.Fatalf("LogicalQueryType = %q, want term", d.LogicalQueryType)
	}
	if d.ExecutionStrategy != "term" {
		t.Fatalf("ExecutionStrategy = %q, want term", d.ExecutionStrategy)
	}
	if d.ReturnedDocs != len(res.Results) {
		t.Fatalf("ReturnedDocs = %d, want %d", d.ReturnedDocs, len(res.Results))
	}
	if d.MatchedDocs != res.TotalResultsCount {
		t.Fatalf("MatchedDocs = %d, want %d", d.MatchedDocs, res.TotalResultsCount)
	}
	if d.ProcessedTokens <= 0 || d.IndexSearches <= 0 || d.PostingEntriesRead <= 0 {
		t.Fatalf("expected positive token/lookups/postings metrics, got %+v", *d)
	}
	if d.Timings.SearchTokens <= 0 || d.Timings.Total < d.Timings.SearchTokens {
		t.Fatalf("unexpected timings: %+v", d.Timings)
	}
	if d.Timings.Total > 10*time.Second {
		t.Fatalf("unexpectedly large timing: %+v", d.Timings)
	}
}

func TestSearchDiagnosticsPrefixStrategy(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchQuery(diagnosticsContext(), PrefixQuery{Field: "title", Prefix: "ba"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.LogicalQueryType != "prefix" {
		t.Fatalf("LogicalQueryType = %q, want prefix", d.LogicalQueryType)
	}
	if d.ExecutionStrategy != "prefix" {
		t.Fatalf("ExecutionStrategy = %q, want prefix", d.ExecutionStrategy)
	}
	if d.FieldsVisited <= 0 || d.IndexSearches <= 0 || d.PostingEntriesRead <= 0 {
		t.Fatalf("expected positive fields/lookups/postings metrics, got %+v", *d)
	}
}

func TestSearchDiagnosticsCountsPipelineProcessingPerFieldGroup(t *testing.T) {
	svc := NewMultiField(
		func(string) (MutableIndex, error) { return newMemoryIndex(), nil },
		WordKeys,
		WithFieldPipelines(map[string]Pipeline{"title": uppercasePipeline{}}),
	)
	if err := svc.Index(context.Background(), document.Document{ID: "doc-1", Fields: map[string]document.FieldData{
		"title": {Value: "Alpha"},
		"body":  {Value: "alpha"},
	}}); err != nil {
		t.Fatalf("Index() error = %v", err)
	}

	res, err := svc.SearchQuery(diagnosticsContext(), TermQuery{Term: "alpha"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.ProcessedTokens != 2 {
		t.Fatalf("ProcessedTokens = %d, want 2 pipeline-group tokens", d.ProcessedTokens)
	}
	if d.FieldsVisited != 2 {
		t.Fatalf("FieldsVisited = %d, want 2", d.FieldsVisited)
	}
	if d.GeneratedKeys != 2 {
		t.Fatalf("GeneratedKeys = %d, want 2", d.GeneratedKeys)
	}
}

func TestSearchDiagnosticsBooleanOrWandStrategy(t *testing.T) {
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

	res, err := svc.SearchQuery(diagnosticsContext(), q, SearchOptions{MaxResults: 2})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.LogicalQueryType != "boolean" {
		t.Fatalf("LogicalQueryType = %q, want boolean", d.LogicalQueryType)
	}
	if d.ExecutionStrategy != "bool_or_wand" {
		t.Fatalf("ExecutionStrategy = %q, want bool_or_wand", d.ExecutionStrategy)
	}
	if d.ReturnedDocs != 2 {
		t.Fatalf("ReturnedDocs = %d, want 2", d.ReturnedDocs)
	}
	if d.Boolean == nil {
		t.Fatal("expected boolean diagnostics")
	}
	if d.Boolean.FastPathSkips != 1 {
		t.Fatalf("FastPathSkips = %d, want 1", d.Boolean.FastPathSkips)
	}
	if len(d.Boolean.FastPathSkipReasons) != 1 || d.Boolean.FastPathSkipReasons[0] != "and_fast_no_must_terms" {
		t.Fatalf("FastPathSkipReasons = %v, want [and_fast_no_must_terms]", d.Boolean.FastPathSkipReasons)
	}
	if !d.Boolean.WAND.Eligible || !d.Boolean.WAND.Used {
		t.Fatalf("unexpected WAND diagnostics: %+v", d.Boolean.WAND)
	}
	if d.Boolean.WAND.ClauseCount != 3 {
		t.Fatalf("WAND ClauseCount = %d, want 3", d.Boolean.WAND.ClauseCount)
	}
	if d.Boolean.WAND.TopK != 2 || d.Boolean.WAND.HeapSize != 2 {
		t.Fatalf("unexpected WAND topK/heap diagnostics: %+v", d.Boolean.WAND)
	}
	if len(d.Boolean.WAND.PostingsPerClause) != 3 {
		t.Fatalf("WAND PostingsPerClause len = %d, want 3", len(d.Boolean.WAND.PostingsPerClause))
	}
	if d.Boolean.WAND.CandidateDocs <= 0 || d.Boolean.WAND.PostingsConsidered <= 0 {
		t.Fatalf("expected positive WAND work counters, got %+v", d.Boolean.WAND)
	}
}

func TestSearchDiagnosticsPhraseStrategy(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchQuery(diagnosticsContext(), PhraseQuery{Phrase: "james doe"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.LogicalQueryType != "phrase" {
		t.Fatalf("LogicalQueryType = %q, want phrase", d.LogicalQueryType)
	}
	if d.ExecutionStrategy != "phrase_exact" {
		t.Fatalf("ExecutionStrategy = %q, want phrase_exact", d.ExecutionStrategy)
	}
	if d.ProcessedTokens <= 0 || d.PostingEntriesRead <= 0 {
		t.Fatalf("expected positive phrase diagnostics, got %+v", *d)
	}
}

func TestSearchDiagnosticsBooleanFallbackStrategy(t *testing.T) {
	svc := buildExecService(t)
	svc.scorer = TFIDF()
	q := &BooleanQuery{Clauses: []BoolClause{
		ShouldClause(PhraseQuery{Phrase: "james doe"}),
		ShouldClause(TermQuery{Term: "banana"}),
	}}

	res, err := svc.SearchQuery(diagnosticsContext(), q, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.LogicalQueryType != "boolean" {
		t.Fatalf("LogicalQueryType = %q, want boolean", d.LogicalQueryType)
	}
	if d.ExecutionStrategy != "bool_fallback" {
		t.Fatalf("ExecutionStrategy = %q, want bool_fallback", d.ExecutionStrategy)
	}
	if d.StrategySkipReason != "wand_not_or_terms_only" {
		t.Fatalf("StrategySkipReason = %q, want wand_not_or_terms_only", d.StrategySkipReason)
	}
}

func TestSearchDiagnosticsBooleanAndFastStrategy(t *testing.T) {
	svc := buildExecService(t)
	q := &BooleanQuery{Clauses: []BoolClause{
		MustClause(TermQuery{Field: "body", Term: "james"}),
		MustClause(TermQuery{Field: "body", Term: "mars"}),
	}}

	res, err := svc.SearchQuery(diagnosticsContext(), q, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.LogicalQueryType != "boolean" {
		t.Fatalf("LogicalQueryType = %q, want boolean", d.LogicalQueryType)
	}
	if d.ExecutionStrategy != "bool_and_fast_sort_merge" {
		t.Fatalf("ExecutionStrategy = %q, want bool_and_fast_sort_merge", d.ExecutionStrategy)
	}
	if d.Boolean == nil {
		t.Fatal("expected boolean diagnostics")
	}
	if !d.Boolean.AndFast.Eligible || !d.Boolean.AndFast.Used || !d.Boolean.AndFast.UsedSortMerge {
		t.Fatalf("unexpected AND fast diagnostics: %+v", d.Boolean.AndFast)
	}
	if d.Boolean.AndFast.DriverGroupSize != 1 || d.Boolean.AndFast.OtherGroupCount != 1 {
		t.Fatalf("unexpected AND fast group diagnostics: %+v", d.Boolean.AndFast)
	}
	if d.Boolean.AndFast.BuiltLookupMaps {
		t.Fatalf("sort-merge path should not build lookup maps: %+v", d.Boolean.AndFast)
	}
	if d.Boolean.AndFast.CandidateDocs != 1 {
		t.Fatalf("AndFast CandidateDocs = %d, want 1", d.Boolean.AndFast.CandidateDocs)
	}
}

func TestSearchDiagnosticsBooleanAndFastDriverInstrumentation(t *testing.T) {
	title := newMemoryIndex()
	body := newMemoryIndex()
	registry := NewDocRegistry()
	alphaDocs := make([]Posting, 0, 60)
	betaDocs := make([]Posting, 0, 60)
	for i := 0; i < 60; i++ {
		id := document.ID(fmt.Sprintf("doc-%d", i))
		ord := registry.GetOrAssign(id)
		alphaDocs = append(alphaDocs, Posting{Ord: ord, Count: 1})
		betaDocs = append(betaDocs, Posting{Ord: ord, Count: 1})
	}
	title.entries["alpha"] = alphaDocs
	body.entries["beta"] = betaDocs

	svc := NewMultiFieldFromIndexes(map[string]Index{
		"title": title,
		"body":  body,
	}, WordKeys, WithDocRegistrySnapshot(registry.Snapshot()))

	q := &BooleanQuery{Clauses: []BoolClause{
		MustClause(TermQuery{Field: "title", Term: "alpha"}),
		MustClause(TermQuery{Field: "body", Term: "beta"}),
	}}

	res, err := svc.SearchQuery(diagnosticsContext(), q, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.ExecutionStrategy != "bool_and_fast_driver" {
		t.Fatalf("ExecutionStrategy = %q, want bool_and_fast_driver", d.ExecutionStrategy)
	}
	if d.Boolean == nil {
		t.Fatal("expected boolean diagnostics")
	}
	if !d.Boolean.AndFast.Eligible || !d.Boolean.AndFast.Used || d.Boolean.AndFast.UsedSortMerge {
		t.Fatalf("unexpected AND fast driver diagnostics: %+v", d.Boolean.AndFast)
	}
	if !d.Boolean.AndFast.BuiltLookupMaps {
		t.Fatalf("expected lookup maps to be built: %+v", d.Boolean.AndFast)
	}
	if d.Boolean.AndFast.DriverGroupSize != 60 || d.Boolean.AndFast.OtherGroupCount != 1 {
		t.Fatalf("unexpected AND fast driver groups: %+v", d.Boolean.AndFast)
	}
	if d.Boolean.AndFast.CandidateDocs != 60 {
		t.Fatalf("AndFast CandidateDocs = %d, want 60", d.Boolean.AndFast.CandidateDocs)
	}
}

func TestSearchDiagnosticsWandSkipReasonWithoutScorer(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys)
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1})
	idx.entries["beta"] = refsForIDs(svc.registry, namedPosting{"doc-b", 1})
	q := &BooleanQuery{Clauses: []BoolClause{
		ShouldClause(TermQuery{Term: "alpha"}),
		ShouldClause(TermQuery{Term: "beta"}),
	}}

	res, err := svc.SearchQuery(diagnosticsContext(), q, SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.LogicalQueryType != "boolean" {
		t.Fatalf("LogicalQueryType = %q, want boolean", d.LogicalQueryType)
	}
	if d.ExecutionStrategy != "bool_or_fast" {
		t.Fatalf("ExecutionStrategy = %q, want bool_or_fast", d.ExecutionStrategy)
	}
	if d.StrategySkipReason != "wand_disabled_no_scorer" {
		t.Fatalf("StrategySkipReason = %q, want wand_disabled_no_scorer", d.StrategySkipReason)
	}
	if d.Boolean == nil {
		t.Fatal("expected boolean diagnostics")
	}
	if d.Boolean.FastPathSkips != 2 {
		t.Fatalf("FastPathSkips = %d, want 2", d.Boolean.FastPathSkips)
	}
	if len(d.Boolean.FastPathSkipReasons) != 2 || d.Boolean.FastPathSkipReasons[1] != "wand_disabled_no_scorer" {
		t.Fatalf("unexpected FastPathSkipReasons: %v", d.Boolean.FastPathSkipReasons)
	}
	if d.Boolean.WAND.Eligible || d.Boolean.WAND.Used || d.Boolean.WAND.SkipReason != "wand_disabled_no_scorer" {
		t.Fatalf("unexpected WAND skip diagnostics: %+v", d.Boolean.WAND)
	}
}

func TestSearchTextDiagnosticsNonNil(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchText(diagnosticsContext(), "james", SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.LogicalQueryType != "term" {
		t.Fatalf("LogicalQueryType = %q, want term", d.LogicalQueryType)
	}
	if d.Timings.Preprocess <= 0 {
		t.Fatalf("expected preprocess timing > 0, got %+v", d.Timings)
	}
}

func TestTypedBooleanDiagnosticsNonNil(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchQuery(diagnosticsContext(), &BooleanQuery{Clauses: []BoolClause{
		MustClause(TermQuery{Field: "title", Term: "james"}),
		MustNotClause(TermQuery{Field: "body", Term: "australia"}),
	}}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchQuery() error = %v", err)
	}
	d := requireDiagnostics(t, res)
	if d.LogicalQueryType == "" || d.ExecutionStrategy == "" {
		t.Fatalf("expected non-empty diagnostics labels, got %+v", *d)
	}
}

func TestSearchQueryPhraseScopeDiagnosticsNonNil(t *testing.T) {
	svc := buildExecService(t)
	ctx := diagnosticsContext()

	cases := []struct {
		name string
		run  func() (*SearchResult, error)
	}{
		{name: "unscoped", run: func() (*SearchResult, error) {
			return svc.SearchQuery(ctx, PhraseQuery{Phrase: "james doe"}, SearchOptions{MaxResults: 10})
		}},
		{name: "explicit field", run: func() (*SearchResult, error) {
			return svc.SearchQuery(ctx, PhraseQuery{Field: "title", Phrase: "james doe"}, SearchOptions{MaxResults: 10})
		}},
		{name: "field subset", run: func() (*SearchResult, error) {
			return svc.SearchQuery(ctx, PhraseQuery{Phrase: "james doe"}, SearchOptions{Fields: []string{"title", "body"}, MaxResults: 10})
		}},
	}

	for _, tc := range cases {
		res, err := tc.run()
		if err != nil {
			t.Fatalf("%s() error = %v", tc.name, err)
		}
		d := requireDiagnostics(t, res)
		if d.LogicalQueryType != "phrase" || d.ExecutionStrategy != "phrase_exact" {
			t.Fatalf("%s diagnostics = %+v, want phrase/phrase_exact", tc.name, *d)
		}
	}
}

func TestSearchQueryNearPhraseScopeDiagnosticsNonNil(t *testing.T) {
	svc := buildExecService(t)
	ctx := diagnosticsContext()

	cases := []struct {
		name string
		run  func() (*SearchResult, error)
	}{
		{name: "unscoped", run: func() (*SearchResult, error) {
			return svc.SearchQuery(ctx, NearPhraseQuery{Phrase: "james doe", Distance: 1}, SearchOptions{MaxResults: 10})
		}},
		{name: "explicit field", run: func() (*SearchResult, error) {
			return svc.SearchQuery(ctx, NearPhraseQuery{Field: "title", Phrase: "james doe", Distance: 1}, SearchOptions{MaxResults: 10})
		}},
		{name: "field subset", run: func() (*SearchResult, error) {
			return svc.SearchQuery(ctx, NearPhraseQuery{Phrase: "james doe", Distance: 1}, SearchOptions{Fields: []string{"title", "body"}, MaxResults: 10})
		}},
	}

	for _, tc := range cases {
		res, err := tc.run()
		if err != nil {
			t.Fatalf("%s() error = %v", tc.name, err)
		}
		d := requireDiagnostics(t, res)
		if d.LogicalQueryType != "phrase_near" || d.ExecutionStrategy != "phrase_near" {
			t.Fatalf("%s diagnostics = %+v, want phrase_near/phrase_near", tc.name, *d)
		}
	}
}

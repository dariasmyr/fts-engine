package fts

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

type memoryIndex struct {
	entries map[string][]Posting
	inserts []struct {
		key string
		ord DocOrd
	}
	searches []string
}

type namedPosting struct {
	id    document.ID
	count uint32
}

func newMemoryIndex() *memoryIndex {
	return &memoryIndex{entries: make(map[string][]Posting)}
}

func (m *memoryIndex) Insert(key string, ord DocOrd) error {
	m.inserts = append(m.inserts, struct {
		key string
		ord DocOrd
	}{key: key, ord: ord})
	return nil
}

func (m *memoryIndex) Search(key string) ([]Posting, error) {
	m.searches = append(m.searches, key)
	return m.entries[key], nil
}

func refsForIDs(reg *DocRegistry, specs ...namedPosting) []Posting {
	out := make([]Posting, 0, len(specs))
	for _, spec := range specs {
		ord := reg.GetOrAssign(spec.id)
		out = append(out, Posting{Ord: ord, Count: spec.count})
	}
	slices.SortFunc(out, func(a, b Posting) int { return cmp.Compare(a.Ord, b.Ord) })
	return out
}

type containsOnlyFilter struct {
	allowed map[string]bool
}

func (f containsOnlyFilter) Add(item []byte) bool { return true }

func (f containsOnlyFilter) Contains(item []byte) bool {
	return f.allowed[string(item)]
}

type buildableContainsFilter struct {
	containsOnlyFilter
	built bool
}

type rejectingFilter struct{}

func (rejectingFilter) Add(item []byte) bool { return false }

func (rejectingFilter) Contains(item []byte) bool { return true }

func (f *buildableContainsFilter) Build() error {
	f.built = true
	return nil
}

func TestNewIgnoresEmptyOption(t *testing.T) {
	svc := New(newMemoryIndex(), WordKeys, &Option{})
	if svc == nil {
		t.Fatal("New() = nil")
	}
}

func TestSearchTextSortAndLimit(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys)
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"a", 3}, namedPosting{"b", 1})
	idx.entries["beta"] = refsForIDs(svc.registry, namedPosting{"a", 1}, namedPosting{"c", 5})

	res, err := svc.SearchText(context.Background(), "alpha beta", SearchOptions{MaxResults: 2})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}

	if res.TotalResultsCount != 3 {
		t.Fatalf("TotalResultsCount = %d, want 3", res.TotalResultsCount)
	}
	if len(res.Results) != 2 {
		t.Fatalf("len(Results) = %d, want 2", len(res.Results))
	}

	if res.Results[0].ID != "a" {
		t.Fatalf("results[0].ID = %q, want %q", res.Results[0].ID, "a")
	}
	if res.Results[1].ID != "c" {
		t.Fatalf("results[1].ID = %q, want %q", res.Results[1].ID, "c")
	}
}

func TestSearchTextTieBreakerByID(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys)
	idx.entries["token"] = refsForIDs(svc.registry, namedPosting{"z", 2}, namedPosting{"b", 2})

	res, err := svc.SearchText(context.Background(), "token", SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}

	if len(res.Results) != 2 {
		t.Fatalf("len(Results) = %d, want 2", len(res.Results))
	}

	if res.Results[0].ID != "b" || res.Results[1].ID != "z" {
		t.Fatalf("unexpected order: %+v", res.Results)
	}
}

func TestSearchTextDiagnosticsDisabledByDefault(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys)
	idx.entries["one"] = refsForIDs(svc.registry, namedPosting{"x", 1})

	res, err := svc.SearchText(context.Background(), "one", SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}
	if res.Diagnostics != nil {
		t.Fatalf("expected nil diagnostics by default, got %+v", res.Diagnostics)
	}
}

func TestSearchTextReturnsDiagnosticsTimings(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys)
	idx.entries["one"] = refsForIDs(svc.registry, namedPosting{"x", 1})

	res, err := svc.SearchText(WithDiagnostics(context.Background()), "one", SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}
	if res.Diagnostics == nil {
		t.Fatal("expected non-nil diagnostics")
	}

	if !res.Diagnostics.Timings.HasPreprocess() || res.Diagnostics.Timings.Preprocess <= 0 {
		t.Fatalf("expected positive preprocess timing, got %+v", res.Diagnostics.Timings)
	}
	if !res.Diagnostics.Timings.HasSearchTokens() || res.Diagnostics.Timings.SearchTokens <= 0 {
		t.Fatalf("expected positive search_tokens timing, got %+v", res.Diagnostics.Timings)
	}
	if !res.Diagnostics.Timings.HasTotal() || res.Diagnostics.Timings.Total <= 0 {
		t.Fatalf("expected positive total timing, got %+v", res.Diagnostics.Timings)
	}
}

func TestIndexDocumentUsesKeyGenerator(t *testing.T) {
	idx := newMemoryIndex()
	keyGen := func(token string) ([]string, error) {
		return []string{token, token + "-alt"}, nil
	}

	svc := New(idx, keyGen)

	err := indexDefaultDoc(context.Background(), svc, "doc-1", "Alpha")
	if err != nil {
		t.Fatalf("Index(doc-1) error = %v", err)
	}

	if len(idx.inserts) != 2 {
		t.Fatalf("insert count = %d, want 2", len(idx.inserts))
	}
}

func TestSearchTextDedupsUniqueMatchesWithinTokenClause(t *testing.T) {
	idx := newMemoryIndex()

	keyGen := func(token string) ([]string, error) {
		return []string{token, token + "-alt"}, nil
	}
	svc := New(idx, keyGen)
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-1", 1}, namedPosting{"doc-2", 1})
	idx.entries["alpha-alt"] = refsForIDs(svc.registry, namedPosting{"doc-1", 2}, namedPosting{"doc-3", 1})

	res, err := svc.SearchText(context.Background(), "alpha", SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}
	if len(res.Results) != 3 {
		t.Fatalf("len(Results) = %d, want 3", len(res.Results))
	}

	hits := map[document.ID]Result{}
	for _, item := range res.Results {
		hits[item.ID] = item
	}

	if got := hits["doc-1"]; got.UniqueMatches != 1 || got.TotalMatches != 3 {
		t.Fatalf("doc-1 = %+v, want UniqueMatches=1 TotalMatches=3", got)
	}
	if got := hits["doc-2"]; got.UniqueMatches != 1 || got.TotalMatches != 1 {
		t.Fatalf("doc-2 = %+v, want UniqueMatches=1 TotalMatches=1", got)
	}
	if got := hits["doc-3"]; got.UniqueMatches != 1 || got.TotalMatches != 1 {
		t.Fatalf("doc-3 = %+v, want UniqueMatches=1 TotalMatches=1", got)
	}
}

func TestSearchTextCountsSeparateTokensIndependently(t *testing.T) {
	idx := newMemoryIndex()

	keyGen := func(token string) ([]string, error) {
		return []string{token, token + "-alt"}, nil
	}
	svc := New(idx, keyGen)
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-1", 1})
	idx.entries["alpha-alt"] = refsForIDs(svc.registry, namedPosting{"doc-1", 1})
	idx.entries["beta"] = refsForIDs(svc.registry, namedPosting{"doc-1", 2})
	idx.entries["beta-alt"] = refsForIDs(svc.registry, namedPosting{"doc-1", 3})

	res, err := svc.SearchText(context.Background(), "alpha beta", SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}
	if len(res.Results) != 1 {
		t.Fatalf("len(Results) = %d, want 1", len(res.Results))
	}
	if got := res.Results[0]; got.UniqueMatches != 2 || got.TotalMatches != 7 {
		t.Fatalf("result = %+v, want UniqueMatches=2 TotalMatches=7", got)
	}
}

func TestSearchTextMustTermsIntersect(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys)
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1}, namedPosting{"doc-c", 1})
	idx.entries["beta"] = refsForIDs(svc.registry, namedPosting{"doc-b", 1}, namedPosting{"doc-c", 3})

	res, err := svc.SearchText(context.Background(), "+alpha +beta", SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}
	if len(res.Results) != 1 {
		t.Fatalf("len(Results) = %d, want 1", len(res.Results))
	}
	if got := res.Results[0]; got.ID != "doc-c" || got.UniqueMatches != 2 || got.TotalMatches != 4 {
		t.Fatalf("result = %+v, want doc-c UniqueMatches=2 TotalMatches=4", got)
	}
}

func TestSearchTextMustNotExcludesMatches(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys)
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1}, namedPosting{"doc-b", 1})
	idx.entries["beta"] = refsForIDs(svc.registry, namedPosting{"doc-b", 1})

	res, err := svc.SearchText(context.Background(), "alpha -beta", SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}
	if len(res.Results) != 1 || res.Results[0].ID != "doc-a" {
		t.Fatalf("unexpected results: %+v", res.Results)
	}
}

func TestSearchTextQuotedPhraseUsesPhraseQuery(t *testing.T) {
	svc := New(newPositionalMemoryIndex(), WordKeys)

	ctx := context.Background()
	if err := indexDefaultDoc(ctx, svc, "doc-a", "james doe"); err != nil {
		t.Fatalf("Index(doc-a) error = %v", err)
	}
	if err := indexDefaultDoc(ctx, svc, "doc-b", "doe james"); err != nil {
		t.Fatalf("Index(doc-b) error = %v", err)
	}

	res, err := svc.SearchText(ctx, `"james doe"`, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}
	if len(res.Results) != 1 || res.Results[0].ID != "doc-a" {
		t.Fatalf("unexpected phrase results: %+v", res.Results)
	}
}

func TestSearchQueryTermTreatsQuotedPhraseAsBagOfWords(t *testing.T) {
	svc := New(newPositionalMemoryIndex(), WordKeys)

	ctx := context.Background()
	if err := indexDefaultDoc(ctx, svc, "doc-a", "james doe"); err != nil {
		t.Fatalf("Index(doc-a) error = %v", err)
	}
	if err := indexDefaultDoc(ctx, svc, "doc-b", "doe only"); err != nil {
		t.Fatalf("Index(doc-b) error = %v", err)
	}
	if err := indexDefaultDoc(ctx, svc, "doc-c", "james only"); err != nil {
		t.Fatalf("Index(doc-c) error = %v", err)
	}

	res, err := svc.SearchQuery(ctx, TermQuery{Term: `"james doe"`}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchQuery() error = %v", err)
	}
	if len(res.Results) != 3 {
		t.Fatalf("len(Results) = %d, want 3", len(res.Results))
	}
}

func TestSearchQueryTermDoesNotTreatMustNotAsSyntax(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys)
	idx.entries["alpha"] = refsForIDs(svc.registry, namedPosting{"doc-a", 1}, namedPosting{"doc-c", 1})
	idx.entries["beta"] = refsForIDs(svc.registry, namedPosting{"doc-b", 1}, namedPosting{"doc-c", 1})

	res, err := svc.SearchQuery(context.Background(), TermQuery{Term: "alpha -beta"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchQuery() error = %v", err)
	}
	if len(res.Results) != 3 {
		t.Fatalf("len(Results) = %d, want 3", len(res.Results))
	}
}

func TestIndexDocumentReturnsErrorWhenFilterAddFails(t *testing.T) {
	idx := newMemoryIndex()
	svc := New(idx, WordKeys, WithFilter(rejectingFilter{}))

	err := indexDefaultDoc(context.Background(), svc, "doc-1", "Alpha")
	if err == nil {
		t.Fatal("Index(doc-1) error = nil, want filter add failure")
	}
}

func TestContextCancellation(t *testing.T) {
	idx := newMemoryIndex()
	svc := New(idx, WordKeys)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := indexDefaultDoc(ctx, svc, "doc-1", "text"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Index(doc-1) err = %v, want context canceled", err)
	}

	_, err := svc.SearchText(ctx, "text", SearchOptions{MaxResults: 10})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("SearchText() err = %v, want context canceled", err)
	}
}

func TestSearchTextSkipsIndexWhenFilterMisses(t *testing.T) {
	idx := newMemoryIndex()

	svc := New(idx, WordKeys, WithFilter(containsOnlyFilter{
		allowed: map[string]bool{"known": true},
	}))
	idx.entries["known"] = refsForIDs(svc.registry, namedPosting{"doc", 1})

	res, err := svc.SearchText(context.Background(), "unknown", SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}

	if res.TotalResultsCount != 0 {
		t.Fatalf("TotalResultsCount = %d, want 0", res.TotalResultsCount)
	}

	if len(idx.searches) != 0 {
		t.Fatalf("index search calls = %d, want 0", len(idx.searches))
	}
}

func TestSearchTextDoesNotAutoBuildBuildableFilter(t *testing.T) {
	idx := newMemoryIndex()

	filter := &buildableContainsFilter{
		containsOnlyFilter: containsOnlyFilter{allowed: map[string]bool{"known": true}},
	}

	svc := New(idx, WordKeys, WithFilter(filter))
	idx.entries["known"] = refsForIDs(svc.registry, namedPosting{"doc", 1})

	if _, err := svc.SearchText(context.Background(), "known", SearchOptions{MaxResults: 10}); err != nil {
		t.Fatalf("SearchText() error = %v", err)
	}

	if filter.built {
		t.Fatal("Build() was called during search, want explicit finalize only")
	}
}

func TestSearchUsesBufferedStaticFilterAfterManualBuild(t *testing.T) {
	idx := newMemoryIndex()

	static := &testStaticFilter{}
	filter := NewBufferedStaticFilter(static)

	svc := New(idx, WordKeys, WithFilter(filter))
	idx.entries["known"] = refsForIDs(svc.registry, namedPosting{"doc", 1})

	if err := indexDefaultDoc(context.Background(), svc, "doc-1", "known"); err != nil {
		t.Fatalf("Index(doc-1) error = %v", err)
	}

	resBefore, err := svc.SearchText(context.Background(), "known", SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() before finalize error = %v", err)
	}
	if resBefore.TotalResultsCount != 1 {
		t.Fatalf("TotalResultsCount before finalize = %d, want 1", resBefore.TotalResultsCount)
	}
	if static.builds != 0 {
		t.Fatalf("static builds before finalize = %d, want 0", static.builds)
	}

	if err := filter.Build(); err != nil {
		t.Fatalf("Build() error = %v", err)
	}
	if static.builds != 1 {
		t.Fatalf("static builds after Build() = %d, want 1", static.builds)
	}

	resAfter, err := svc.SearchText(context.Background(), "known", SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchText() after Build() error = %v", err)
	}
	if resAfter.TotalResultsCount != 1 {
		t.Fatalf("TotalResultsCount after Build() = %d, want 1", resAfter.TotalResultsCount)
	}
}

func TestBuildFilterBuildsBuildableFilter(t *testing.T) {
	idx := newMemoryIndex()
	filter := &buildableContainsFilter{}

	svc := New(idx, WordKeys, WithFilter(filter))

	if err := svc.BuildFilter(); err != nil {
		t.Fatalf("BuildFilter() error = %v", err)
	}

	if !filter.built {
		t.Fatal("BuildFilter() did not call Build()")
	}
}

func TestBuildFilterSkipsNonBuildableFilter(t *testing.T) {
	idx := newMemoryIndex()
	svc := New(idx, WordKeys, WithFilter(containsOnlyFilter{allowed: map[string]bool{"known": true}}))

	if err := svc.BuildFilter(); err != nil {
		t.Fatalf("BuildFilter() error = %v", err)
	}
}

package fts

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

type execPrefixPositionalMemoryIndex struct {
	*positionalMemoryIndex
}

func newExecPrefixPositionalMemoryIndex() *execPrefixPositionalMemoryIndex {
	return &execPrefixPositionalMemoryIndex{positionalMemoryIndex: newPositionalMemoryIndex()}
}

func (p *execPrefixPositionalMemoryIndex) SearchPrefix(prefix string) ([]Posting, error) {
	merged := make(map[DocOrd]uint32)
	for key, docs := range p.postings {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		for _, doc := range docs {
			merged[doc.Ord] += doc.Count
		}
	}

	out := make([]Posting, 0, len(merged))
	for ord, count := range merged {
		out = append(out, Posting{Ord: ord, Count: count})
	}
	slices.SortFunc(out, func(a, b Posting) int { return cmp.Compare(a.Ord, b.Ord) })
	return out, nil
}

func buildExecService(t *testing.T) *Service {
	t.Helper()
	factory := func(name string) (MutableIndex, error) { return newExecPrefixPositionalMemoryIndex(), nil }
	svc := NewMultiField(factory, WordKeys)
	ctx := context.Background()
	seed := map[string]map[string]string{
		"doc-a": {"title": "james doe", "body": "speech at inauguration"},
		"doc-b": {"title": "banana split", "body": "james said banana is tasty"},
		"doc-c": {"title": "australia", "body": "james visited australia"},
		"doc-d": {"title": "mars rover", "body": "james likes mars exploration"},
	}
	for id, fields := range seed {
		docFields := make(map[string]document.FieldData, len(fields))
		for name, value := range fields {
			docFields[name] = document.FieldData{Text: value}
		}
		if err := svc.Index(ctx, document.Document{ID: document.ID(id), Fields: docFields}); err != nil {
			t.Fatalf("Index(%s) error = %v", id, err)
		}
	}
	return svc
}

func TestSearchAPITermQuery(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchQuery(context.Background(), TermQuery{Term: "james"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(res.Results) != 4 {
		t.Fatalf("len(results) = %d, want 4", len(res.Results))
	}
}

func TestSearchAPIFieldScopedTerm(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchQuery(context.Background(), TermQuery{Field: "title", Term: "james"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(res.Results) != 1 || res.Results[0].ID != "doc-a" {
		t.Fatalf("results = %+v, want only doc-a", res.Results)
	}
}

func TestSearchAPIPhraseQuery(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchQuery(context.Background(), PhraseQuery{Phrase: "james doe"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(res.Results) != 1 || res.Results[0].ID != "doc-a" {
		t.Fatalf("results = %+v, want only doc-a", res.Results)
	}
}

func TestSearchAPIPrefixQuery(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchQuery(context.Background(), PrefixQuery{Field: "title", Prefix: "j"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	ids := make(map[document.ID]bool, len(res.Results))
	for _, r := range res.Results {
		ids[r.ID] = true
	}
	if !ids["doc-a"] || ids["doc-b"] || ids["doc-c"] || ids["doc-d"] {
		t.Fatalf("unexpected prefix results: %+v", res.Results)
	}
}

func TestSearchAPIBooleanMustIntersects(t *testing.T) {
	svc := buildExecService(t)
	q := &BooleanQuery{Clauses: []BoolClause{
		MustClause(TermQuery{Term: "james"}),
		MustClause(TermQuery{Term: "australia"}),
	}}

	res, err := svc.SearchQuery(context.Background(), q, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(res.Results) != 1 || res.Results[0].ID != "doc-c" {
		t.Fatalf("results = %+v, want only doc-c", res.Results)
	}
}

func TestSearchAPIBooleanMustNotExcludes(t *testing.T) {
	svc := buildExecService(t)
	q := &BooleanQuery{Clauses: []BoolClause{
		ShouldClause(TermQuery{Term: "james"}),
		MustNotClause(TermQuery{Term: "australia"}),
	}}

	res, err := svc.SearchQuery(context.Background(), q, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	ids := make(map[document.ID]bool, len(res.Results))
	for _, r := range res.Results {
		ids[r.ID] = true
	}
	if ids["doc-c"] || !ids["doc-a"] || !ids["doc-b"] || !ids["doc-d"] {
		t.Fatalf("unexpected results: %+v", res.Results)
	}
}

func TestSearchAPINilQueryReturnsEmpty(t *testing.T) {
	svc := buildExecService(t)

	res, err := svc.SearchQuery(context.Background(), nil, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(res.Results) != 0 {
		t.Fatalf("results = %+v, want empty", res.Results)
	}
}

func TestSearchAPIParsedQuery(t *testing.T) {
	svc := buildExecService(t)
	q, err := ParseQuery(`+james -australia "james doe"`)
	if err != nil {
		t.Fatalf("ParseQuery() error = %v", err)
	}

	res, err := svc.SearchQuery(context.Background(), q, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(res.Results) == 0 || res.Results[0].ID != "doc-a" {
		t.Fatalf("results = %+v, want doc-a first", res.Results)
	}
	for _, r := range res.Results {
		if r.ID == "doc-c" {
			t.Fatalf("doc-c should be excluded: %+v", res.Results)
		}
	}
}

func TestSearchAPIParsedNestedQuery(t *testing.T) {
	svc := buildExecService(t)
	q, err := ParseQuery(`+(title:james title:australia) +body:visited`)
	if err != nil {
		t.Fatalf("ParseQuery() error = %v", err)
	}

	res, err := svc.SearchQuery(context.Background(), q, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(res.Results) != 1 || res.Results[0].ID != "doc-c" {
		t.Fatalf("results = %+v, want only doc-c", res.Results)
	}
}

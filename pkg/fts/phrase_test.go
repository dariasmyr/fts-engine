package fts

import (
	"context"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

type positionalMemoryIndex struct {
	postings  map[string][]Posting
	positions map[string]map[DocOrd][]uint32
}

func newPositionalMemoryIndex() *positionalMemoryIndex {
	return &positionalMemoryIndex{
		postings:  make(map[string][]Posting),
		positions: make(map[string]map[DocOrd][]uint32),
	}
}

func (p *positionalMemoryIndex) Insert(key string, ord DocOrd) error {
	p.bumpCount(key, ord)
	return nil
}

func (p *positionalMemoryIndex) InsertAt(key string, pos uint32, ord DocOrd) error {
	p.bumpCount(key, ord)
	if _, ok := p.positions[key]; !ok {
		p.positions[key] = make(map[DocOrd][]uint32)
	}
	ps := append(p.positions[key][ord], pos)
	slices.Sort(ps)
	p.positions[key][ord] = ps
	return nil
}

func (p *positionalMemoryIndex) bumpCount(key string, ord DocOrd) {
	entries := p.postings[key]
	for i := range entries {
		if entries[i].Ord == ord {
			entries[i].Count++
			p.postings[key] = entries
			return
		}
	}
	p.postings[key] = append(entries, Posting{Ord: ord, Count: 1})
}

func (p *positionalMemoryIndex) Search(key string) ([]Posting, error) {
	return p.postings[key], nil
}

func (p *positionalMemoryIndex) SearchPositional(key string) ([]PositionalPosting, error) {
	entries := p.postings[key]
	out := make([]PositionalPosting, 0, len(entries))
	for _, entry := range entries {
		out = append(out, PositionalPosting{
			Ord:       entry.Ord,
			Positions: p.positions[key][entry.Ord],
		})
	}
	return out, nil
}

func TestSearchQueryPhraseMatchesExactOrder(t *testing.T) {
	svc := New(newPositionalMemoryIndex(), WordKeys)

	ctx := context.Background()
	docs := map[string]string{
		"doc-a": "james doe gave a speech",
		"doc-b": "doe speech today james was there",
		"doc-c": "james doe said james doe again",
	}
	for id, content := range docs {
		if err := indexDefaultDoc(ctx, svc, document.ID(id), content); err != nil {
			t.Fatalf("index %s: %v", id, err)
		}
	}

	res, err := svc.SearchQuery(ctx, PhraseQuery{Phrase: "james doe"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchQuery() error = %v", err)
	}

	hits := map[document.ID]int{}
	for _, r := range res.Results {
		hits[r.ID] = r.TotalMatches
	}

	if _, ok := hits["doc-a"]; !ok {
		t.Fatalf("expected doc-a to match, got %+v", res.Results)
	}
	if _, ok := hits["doc-b"]; ok {
		t.Fatalf("doc-b should not match, got %+v", res.Results)
	}
	if got := hits["doc-c"]; got != 2 {
		t.Fatalf("doc-c TotalMatches = %d, want 2", got)
	}
}

func TestSearchQueryPhraseSingleTokenFallsBackToSearch(t *testing.T) {
	svc := New(newPositionalMemoryIndex(), WordKeys)

	ctx := context.Background()
	if err := indexDefaultDoc(ctx, svc, "doc-a", "hello world"); err != nil {
		t.Fatalf("Index(doc-a) error = %v", err)
	}

	res, err := svc.SearchQuery(ctx, PhraseQuery{Phrase: "hello"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchQuery() error = %v", err)
	}
	if len(res.Results) != 1 || res.Results[0].ID != "doc-a" {
		t.Fatalf("unexpected phrase results: %+v", res.Results)
	}
}

func TestSearchQueryPhraseEmptyQuery(t *testing.T) {
	svc := New(newPositionalMemoryIndex(), WordKeys)

	ctx := context.Background()
	_ = indexDefaultDoc(ctx, svc, "doc-a", "hello world")

	res, err := svc.SearchQuery(ctx, PhraseQuery{Phrase: "   "}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchQuery() error = %v", err)
	}
	if len(res.Results) != 0 {
		t.Fatalf("len(Results) = %d, want 0", len(res.Results))
	}
}

func TestSearchQueryPhraseSkipsNonPositionalIndexes(t *testing.T) {
	svc := New(newMemoryIndex(), WordKeys)

	ctx := context.Background()
	if err := indexDefaultDoc(ctx, svc, "doc-a", "james doe"); err != nil {
		t.Fatalf("Index(doc-a) error = %v", err)
	}

	res, err := svc.SearchQuery(ctx, PhraseQuery{Phrase: "james doe"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchQuery() error = %v", err)
	}
	if len(res.Results) != 0 {
		t.Fatalf("len(Results) = %d, want 0", len(res.Results))
	}
}

func TestSearchQueryPhraseMergesMultipleKeys(t *testing.T) {
	keyGen := func(token string) ([]string, error) {
		return []string{token, token + "-alt"}, nil
	}
	svc := New(newPositionalMemoryIndex(), keyGen)

	ctx := context.Background()
	if err := indexDefaultDoc(ctx, svc, "doc-a", "james doe james doe"); err != nil {
		t.Fatalf("Index(doc-a) error = %v", err)
	}

	res, err := svc.SearchQuery(ctx, PhraseQuery{Phrase: "james doe"}, SearchOptions{MaxResults: 10})
	if err != nil {
		t.Fatalf("SearchQuery() error = %v", err)
	}
	if len(res.Results) != 1 {
		t.Fatalf("len(Results) = %d, want 1", len(res.Results))
	}
	if got := res.Results[0].TotalMatches; got != 2 {
		t.Fatalf("TotalMatches = %d, want 2", got)
	}
}

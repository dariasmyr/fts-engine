package service

import (
	"errors"
	"strconv"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestServiceLifecycle(t *testing.T) {
	ctx := t.Context()
	client, calls := modelServiceTestClient(t, 512)
	for _, disk := range []bool{false, true} {
		cfg := defaultModelConfig(t, client)
		if disk {
			cfg.Persistence = &PersistenceConfig{Path: t.TempDir()}
		}
		svc, err := New(ctx, client, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if (svc.Statistics().Storage != nil) != disk {
			t.Fatal("storage mode")
		}
		if disk {
			if _, err := New(ctx, client, cfg); !errors.Is(err, index.ErrGenerationExists) {
				t.Fatal(err)
			}
			svc, err = Open(ctx, client, OpenOptions{Path: cfg.Persistence.Path, Representation: vector.Int8})
			if err != nil {
				t.Fatal(err)
			}
			if svc.index != svc.store.Index() || svc.index.Config().Representation != vector.Int8 || svc.store.Contract().Pipeline != cfg.Pipeline {
				t.Fatal("wrong restored binding")
			}
		}
		for _, opts := range []SearchOptions{{MaxResults: -1}, {EfSearch: -1}, {VisitLimit: -1}, {EfSearch: 201}} {
			if _, err := svc.Search(ctx, "query", opts); !errors.Is(err, index.ErrInvalidQueryConfig) {
				t.Fatalf("accepted %+v", opts)
			}
			if _, err := svc.SearchDocument(ctx, document.Document{}, opts); !errors.Is(err, index.ErrInvalidQueryConfig) {
				t.Fatalf("document search with %+v: %v", opts, err)
			}
		}
		if len(*calls) != 0 {
			t.Fatal("embedded invalid request")
		}
	}
}

func TestSearchDefaultsAndCommittedCounts(t *testing.T) {
	ctx := t.Context()
	client, _ := modelServiceTestClient(t, 512)
	for _, limit := range []int{3, 200} {
		cfg := defaultModelConfig(t, client)
		cfg.Index.Operational.SearchDefaults.EfSearch = limit
		svc, err := New(ctx, client, cfg)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 25 {
			doc := document.Document{ID: document.ID(strconv.Itoa(i)), Fields: map[string]document.FieldData{"body": {Text: "text"}}}
			if err := svc.AddDocument(ctx, doc); err != nil {
				t.Fatal(err)
			}
		}
		if err := svc.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := svc.DeleteDocument(ctx, "0"); err != nil {
			t.Fatal(err)
		}
		if stats := svc.Statistics(); !stats.Pending || stats.Documents != 25 || stats.LiveVectors != 25 || stats.StaleVectors != 0 {
			t.Fatal(stats)
		}
		got, err := svc.Search(ctx, "text", SearchOptions{})
		if err != nil || len(got.Hits) != min(10, limit) {
			t.Fatalf("limit %d: %d hits, %v", limit, len(got.Hits), err)
		}
		if limit == 200 {
			for _, maxResults := range []int{20, 25} {
				got, err := svc.Search(ctx, "text", SearchOptions{MaxResults: maxResults, EfSearch: 200})
				if err != nil || len(got.Hits) != maxResults || got.CandidateChunks != 25 {
					t.Fatalf("MaxResults=%d: %d hits from %d candidates, %v", maxResults, len(got.Hits), got.CandidateChunks, err)
				}
			}
		}
		if err := svc.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if stats := svc.Statistics(); stats.Pending || stats.Documents != 24 || stats.LiveVectors != 24 || stats.StaleVectors != 1 {
			t.Fatal(stats)
		}
	}
}

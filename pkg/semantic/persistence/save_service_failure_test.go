package persistence_test

import (
	"errors"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"

	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func TestCommitAndSaveServiceRetriesStaleGeneration(t *testing.T) {
	t.Parallel()

	ctx, root := t.Context(), t.TempDir()
	client := persistentTestClient(t, "v1")
	svc, err := service.New(client, persistentTestConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.AddDocument(ctx, testDocument("alpha", "alpha")); err != nil {
		t.Fatal(err)
	}
	first := semanticpersist.SaveOptions{ExpectedCurrentGeneration: &semanticpersist.Generation{}}
	previous, err := semanticpersist.CommitAndSaveService(ctx, root, svc, first)
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.AddDocument(ctx, testDocument("beta", "beta")); err != nil {
		t.Fatal(err)
	}
	if _, err := semanticpersist.CommitAndSaveService(ctx, root, svc, first); !errors.Is(err, semanticpersist.ErrStaleGeneration) {
		t.Fatalf("CommitAndSaveService() error = %v, want ErrStaleGeneration", err)
	}
	result, err := svc.Search(ctx, "beta", 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "alpha" {
		t.Fatalf("Search() after stale save hits = %+v, want only alpha", result.Hits)
	}

	retried, err := semanticpersist.CommitAndSaveService(ctx, root, svc, semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &previous,
	})
	if err != nil {
		t.Fatalf("CommitAndSaveService() retry: %v", err)
	}
	if retried.ID != previous.ID+1 {
		t.Fatalf("retry generation = %d, want %d", retried.ID, previous.ID+1)
	}
	assertSearchHit(t, svc, "beta", "beta")
	loaded, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: client})
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Generation != retried || loaded.Service == nil {
		t.Fatalf("Load() must return a service at retry generation %d, got generation %d", retried.ID, loaded.Generation.ID)
	}
	assertSearchHit(t, loaded.Service, "beta", "beta")
}

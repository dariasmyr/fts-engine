package service_test

import (
	"errors"
	"testing"

	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func TestServiceStaleWriterRequiresReopen(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	client := persistentTestClient(t, "v1")
	cfg := persistentTestConfig(t, client)
	cfg.Persistence = &service.PersistenceConfig{Path: root}
	a, err := service.New(ctx, client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.AddDocument(ctx, testDocument("alpha", "alpha")); err != nil {
		t.Fatal(err)
	}
	if stats := a.Statistics(); stats.Documents != 0 || !stats.Pending || stats.Storage.Generation.ID != 1 {
		t.Fatal(stats)
	}
	if err := a.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	open := func() *service.Service {
		b, err := service.Open(ctx, client, service.OpenOptions{Path: root})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	b := open()
	if err := b.AddDocument(ctx, testDocument("beta", "beta")); err != nil {
		t.Fatal(err)
	}
	if err := a.ReplaceDocument(ctx, testDocument("alpha", "alpha")); err != nil {
		t.Fatal(err)
	}
	if err := a.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := b.Commit(ctx); !errors.Is(err, semanticpersist.ErrStaleGeneration) {
			t.Fatal(err)
		}
	}
	if stats := b.Statistics(); stats.Documents != 1 || !stats.Pending || stats.Storage.State != semanticpersist.StoreStale {
		t.Fatal(stats)
	}
	assertSearchHit(t, b, "beta", "alpha")
	b = open()
	if err := b.AddDocument(ctx, testDocument("beta", "beta")); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	restored := open()
	if stats := restored.Statistics(); stats.Documents != 2 || stats.Pending || stats.Storage.Generation != b.Statistics().Storage.Generation {
		t.Fatal(stats)
	}
	assertSearchHit(t, restored, "beta", "beta")
}

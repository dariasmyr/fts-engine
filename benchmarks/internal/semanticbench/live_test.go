package semanticbench

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func TestLiveAndPrecomputedSearch(t *testing.T) {
	wiki, _ := wikiInputs(t)
	var calls atomic.Int64
	client, err := embedding.NewClient(wikiModel(), func(ctx context.Context, texts []string) ([][]float32, error) {
		calls.Add(1)
		return wikiEmbed(ctx, texts)
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	cfg.Persistence = &service.PersistenceConfig{Path: filepath.Join(t.TempDir(), "live")}
	opts := LiveOptions{Config: cfg, Workers: 2, Batch: 1, Lexical: true, Compact: true, Retain: 1}
	r, err := RunWiki(t.Context(), wiki, 2, []string{"plantlife"}, client, opts)
	if err != nil {
		t.Fatal(err)
	}
	if r.Errors != 0 || r.Lexical.Documents != 2 || r.Documents != 2 || r.Queries != 1 || r.Hits != 2 ||
		r.DocumentEmbed.Calls != 2 || r.DocumentEmbed.Texts != 2 || r.QueryEmbed.Calls != 1 || r.QueryEmbed.Texts != 2 {
		t.Fatalf("unexpected phases: %+v", r)
	}
	if len(r.Checkpoints) != 2 || r.Checkpoints[1].Generation != 3 || !r.Compact.Result.Changed ||
		r.Compact.Before.Segments != 2 || r.Compact.After.Segments != 1 || r.Compact.Pruned.RemovedGenerations != 2 {
		t.Fatalf("checkpoints=%+v maintenance=%+v", r.Checkpoints, r.Compact)
	}
	data, err := loadDataset("testdata/wiki-v1", true)
	if err != nil {
		t.Fatal(err)
	}
	store, _, err := buildStore(t.Context(), data, t.TempDir(), defaultBuildOptions())
	if err != nil {
		t.Fatal(err)
	}
	got, err := store.Index().Search(t.Context(), data.Queries[0], 2, index.QueryConfig{})
	if err != nil || len(got.Hits) != 2 || calls.Load() != 3 {
		t.Fatalf("precomputed search: hits=%v calls=%d err=%v", got.Hits, calls.Load(), err)
	}
}

func TestLiveEmbeddingBatchesAreIndependentOfCommits(t *testing.T) {
	wiki, _ := wikiInputs(t)
	client, err := embedding.NewClient(wikiModel(), wikiEmbed)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	opts := LiveOptions{Config: cfg, Workers: 2, Batch: 2, EmbedBatch: 32}
	r, err := RunWiki(t.Context(), wiki, 2, []string{"plantlife"}, client, opts)
	if err != nil {
		t.Fatal(err)
	}
	if r.DocumentEmbed.Calls != 1 || r.DocumentEmbed.Texts != 2 || len(r.Checkpoints) != 1 || r.Hits != 2 {
		t.Fatalf("unexpected batched run: %+v", r)
	}
}

func TestLiveFailureAndCancellation(t *testing.T) {
	wiki, _ := wikiInputs(t)
	failure := errors.New("provider unavailable")
	cfg, err := service.DefaultConfig(wikiModel())
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"document", "query", "cancel"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client, err := embedding.NewClient(wikiModel(), func(ctx context.Context, texts []string) ([][]float32, error) {
				if phase == "cancel" {
					cancel()
					return nil, ctx.Err()
				}
				if phase == "query" && len(texts) == 1 {
					return wikiEmbed(ctx, texts)
				}
				return nil, failure
			})
			if err != nil {
				t.Fatal(err)
			}
			r, err := RunWiki(ctx, wiki, 2, []string{"plantlife"}, client, LiveOptions{Config: cfg, Workers: 2, Batch: 2})
			want := failure
			if phase == "cancel" {
				want = context.Canceled
			}
			if !errors.Is(err, want) || r.Errors != 1 || r.Queries != 0 || r.SearchTime != 0 {
				t.Fatalf("report=%+v err=%v", r, err)
			}
			if phase == "query" {
				if r.Documents != 2 || r.QueryEmbed.Errors != 1 || r.DocumentEmbed.Errors != 0 {
					t.Fatalf("query failure: %+v", r)
				}
			} else if r.Documents != 0 || r.DocumentEmbed.Errors == 0 || r.QueryEmbed.Calls != 0 {
				t.Fatalf("failed batch was committed: %+v", r)
			}
		})
	}
}

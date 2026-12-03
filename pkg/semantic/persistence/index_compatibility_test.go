package persistence

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestCheckSameIndex(t *testing.T) {
	t.Parallel()

	idx := newTestIndex(t)
	pipeline := service.PipelineConfig{
		Model: embedding.Model{
			ID: "model", Revision: "v1", Dimensions: 2, ContextTokens: 128,
			DocumentPrefix: "document: ", QueryPrefix: "query: ",
		},
		Chunking:                chunk.Config{TargetBytes: 32, MaxBytes: 48, OverlapBytes: 4},
		EncodingBehaviorVersion: service.CurrentEncodingBehaviorVersion,
		Limits: service.EncodingLimits{
			MaxFields: 4, MaxSourceBytes: 1024, MaxEmbeddingBytes: 64,
		},
	}
	base := statecodec.IndexMetadata{
		Pipeline: &pipeline,
		IndexMetadata: index.IndexMetadata{
			Revision: index.Revision{
				ID:     index.IndexID{1},
				Config: idx.Config(),
			},
		},
	}

	tests := []struct {
		name   string
		mutate func(*statecodec.IndexMetadata)
		want   error
	}{
		{
			name: "index identity",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.ID[0]++
			},
			want: ErrIndexIdentityMismatch,
		},
		{
			name: "index dimensions",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Config.Dimensions++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index metric",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Config.Metric = vector.MetricCosine
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index build config",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Config.Build.Seed++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index live vector limit",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Config.Operational.Capacity.MaxLiveVectors++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index segment limit",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Config.Operational.Capacity.MaxSegments++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index ingestion limit",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Config.Operational.Ingestion.MaxChunksPerDocument++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index result limit",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Config.Operational.Search.MaxResults++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index search ceiling",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Config.Operational.Search.MaxEfSearch++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index search default",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Config.Operational.SearchDefaults.EfSearch++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "persistence mode",
			mutate: func(metadata *statecodec.IndexMetadata) {
				metadata.Pipeline = nil
			},
			want: ErrPersistenceModeMismatch,
		},
		{
			name: "pipeline model ID",
			mutate: func(metadata *statecodec.IndexMetadata) {
				pipeline := *metadata.Pipeline
				pipeline.Model.ID = "other-model"
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline model revision",
			mutate: func(metadata *statecodec.IndexMetadata) {
				pipeline := *metadata.Pipeline
				pipeline.Model.Revision = "v2"
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline document prefix",
			mutate: func(metadata *statecodec.IndexMetadata) {
				pipeline := *metadata.Pipeline
				pipeline.Model.DocumentPrefix = "doc: "
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline query prefix",
			mutate: func(metadata *statecodec.IndexMetadata) {
				pipeline := *metadata.Pipeline
				pipeline.Model.QueryPrefix = "search: "
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline chunking",
			mutate: func(metadata *statecodec.IndexMetadata) {
				pipeline := *metadata.Pipeline
				pipeline.Chunking.TargetBytes++
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline behavior version",
			mutate: func(metadata *statecodec.IndexMetadata) {
				pipeline := *metadata.Pipeline
				pipeline.EncodingBehaviorVersion++
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline field limit",
			mutate: func(metadata *statecodec.IndexMetadata) {
				pipeline := *metadata.Pipeline
				pipeline.Limits.MaxFields++
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline source limit",
			mutate: func(metadata *statecodec.IndexMetadata) {
				pipeline := *metadata.Pipeline
				pipeline.Limits.MaxSourceBytes++
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline embedding limit",
			mutate: func(metadata *statecodec.IndexMetadata) {
				pipeline := *metadata.Pipeline
				pipeline.Limits.MaxEmbeddingBytes++
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			candidate := base
			pipeline := *base.Pipeline
			candidate.Pipeline = &pipeline
			test.mutate(&candidate)
			if err := checkSameIndex(base, candidate.ID, candidate.Config, candidate.Pipeline); !errors.Is(err, test.want) {
				t.Fatalf("checkSameIndex() error = %v, want %v", err, test.want)
			}
		})
	}
}

func TestSaveRejectsImmutableIndexConfigChangeBeforeWriting(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	first, err := Save(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}

	indexMetadata, err := idx.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	indexMetadata.Revision.Config.Operational.Capacity.MaxLiveVectors++
	changed, err := index.Restore(ctx, indexMetadata)
	if err != nil {
		t.Fatal(err)
	}
	addTestDocumentSegment(t, ctx, changed, "new", []float32{2, 1})

	beforeGenerations := directoryEntryNames(t, newLayout(root).generations)
	beforeSegments := directoryEntryNames(t, newLayout(root).segments)
	if _, err := Save(ctx, root, changed, SaveOptions{ExpectedCurrentGeneration: &first}); !errors.Is(err, ErrImmutableConfigMismatch) {
		t.Fatalf("Save() error = %v, want ErrImmutableConfigMismatch", err)
	}
	afterGenerations := directoryEntryNames(t, newLayout(root).generations)
	afterSegments := directoryEntryNames(t, newLayout(root).segments)
	if len(afterGenerations) != len(beforeGenerations) {
		t.Fatalf("generation count after rejected save = %d, want %d", len(afterGenerations), len(beforeGenerations))
	}
	if len(afterSegments) != len(beforeSegments) {
		t.Fatalf("segment count after rejected save = %d, want %d", len(afterSegments), len(beforeSegments))
	}
	currentResult, err := Load(ctx, root, LoadOptions{})
	current := currentResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if current.ID != first.ID {
		t.Fatalf("CURRENT generation = %d, want %d", current.ID, first.ID)
	}
}

func TestSaveRejectsPipelineAndPersistenceModeChanges(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	client := newLineageTestClient(t)
	config, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	semanticService, err := service.New(client, config)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("pipeline config", func(t *testing.T) {
		root := t.TempDir()
		first, err := SaveService(ctx, root, semanticService, SaveOptions{ExpectedCurrentGeneration: &Generation{}})
		if err != nil {
			t.Fatal(err)
		}
		changedConfig := config
		changedConfig.Pipeline.Limits.MaxSourceBytes++
		changedIndex := serviceIndexCopy(t, ctx, semanticService)
		changedService, err := service.Restore(changedIndex, client, changedConfig.Pipeline)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := CommitAndSaveService(ctx, root, changedService, SaveOptions{ExpectedCurrentGeneration: &first}); !errors.Is(err, ErrImmutableConfigMismatch) {
			t.Fatalf("CommitAndSave() error = %v, want ErrImmutableConfigMismatch", err)
		}
	})

	t.Run("model backed to raw", func(t *testing.T) {
		root := t.TempDir()
		first, err := SaveService(ctx, root, semanticService, SaveOptions{ExpectedCurrentGeneration: &Generation{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Save(ctx, root, serviceIndexCopy(t, ctx, semanticService), SaveOptions{ExpectedCurrentGeneration: &first}); !errors.Is(err, ErrPersistenceModeMismatch) {
			t.Fatalf("Save() error = %v, want ErrPersistenceModeMismatch", err)
		}
	})

	t.Run("raw to model backed", func(t *testing.T) {
		root := t.TempDir()
		first, err := Save(ctx, root, serviceIndexCopy(t, ctx, semanticService), SaveOptions{ExpectedCurrentGeneration: &Generation{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := CommitAndSaveService(ctx, root, semanticService, SaveOptions{ExpectedCurrentGeneration: &first}); !errors.Is(err, ErrPersistenceModeMismatch) {
			t.Fatalf("CommitAndSave() error = %v, want ErrPersistenceModeMismatch", err)
		}
	})
}

func serviceIndexCopy(t *testing.T, ctx context.Context, semanticService *service.Service) *index.Index {
	t.Helper()
	indexMetadata, err := semanticService.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := index.Restore(ctx, indexMetadata)
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

func directoryEntryNames(t *testing.T, directory string) []string {
	t.Helper()

	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	return names
}

func newLineageTestClient(t *testing.T) embedding.Client {
	t.Helper()

	client, err := embedding.NewClient(
		embedding.Model{ID: "lineage-test", Revision: "v1", Dimensions: 2, ContextTokens: 128},
		func(_ context.Context, texts []string) ([][]float32, error) {
			vectors := make([][]float32, len(texts))
			for i := range vectors {
				vectors[i] = []float32{1, 0}
			}
			return vectors, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

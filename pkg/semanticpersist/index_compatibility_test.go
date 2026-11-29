package semanticpersist

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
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
	base := ssta.IndexState{
		Pipeline: &pipeline,
		IndexMetadata: index.IndexMetadata{
			ID:     index.IndexID{1},
			Config: idx.Config(),
		},
	}

	tests := []struct {
		name   string
		mutate func(*ssta.IndexState)
		want   error
	}{
		{
			name: "index identity",
			mutate: func(metadata *ssta.IndexState) {
				metadata.ID[0]++
			},
			want: ErrIndexIdentityMismatch,
		},
		{
			name: "index dimensions",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Config.Dimensions++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index metric",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Config.Metric = vector.MetricCosine
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index build config",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Config.Build.Seed++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index live vector limit",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Config.Operational.Capacity.MaxLiveVectors++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index segment limit",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Config.Operational.Capacity.MaxSegments++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index ingestion limit",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Config.Operational.Ingestion.MaxChunksPerDocument++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index result limit",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Config.Operational.Search.MaxResults++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index search ceiling",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Config.Operational.Search.MaxEfSearch++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "index search default",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Config.Operational.SearchDefaults.EfSearch++
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "persistence mode",
			mutate: func(metadata *ssta.IndexState) {
				metadata.Pipeline = nil
			},
			want: ErrPersistenceModeMismatch,
		},
		{
			name: "pipeline model ID",
			mutate: func(metadata *ssta.IndexState) {
				pipeline := *metadata.Pipeline
				pipeline.Model.ID = "other-model"
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline model revision",
			mutate: func(metadata *ssta.IndexState) {
				pipeline := *metadata.Pipeline
				pipeline.Model.Revision = "v2"
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline document prefix",
			mutate: func(metadata *ssta.IndexState) {
				pipeline := *metadata.Pipeline
				pipeline.Model.DocumentPrefix = "doc: "
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline query prefix",
			mutate: func(metadata *ssta.IndexState) {
				pipeline := *metadata.Pipeline
				pipeline.Model.QueryPrefix = "search: "
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline chunking",
			mutate: func(metadata *ssta.IndexState) {
				pipeline := *metadata.Pipeline
				pipeline.Chunking.TargetBytes++
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline behavior version",
			mutate: func(metadata *ssta.IndexState) {
				pipeline := *metadata.Pipeline
				pipeline.EncodingBehaviorVersion++
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline field limit",
			mutate: func(metadata *ssta.IndexState) {
				pipeline := *metadata.Pipeline
				pipeline.Limits.MaxFields++
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline source limit",
			mutate: func(metadata *ssta.IndexState) {
				pipeline := *metadata.Pipeline
				pipeline.Limits.MaxSourceBytes++
				metadata.Pipeline = &pipeline
			},
			want: ErrImmutableConfigMismatch,
		},
		{
			name: "pipeline embedding limit",
			mutate: func(metadata *ssta.IndexState) {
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

func TestExportRejectsImmutableIndexConfigChangeBeforeWriting(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	first, err := ExportTo(ctx, root, idx, ExportOptions{ExpectedGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}

	indexMetadata, segmentIndexes, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	indexMetadata.Config.Operational.Capacity.MaxLiveVectors++
	changed, err := index.Restore(ctx, indexMetadata, segmentIndexes)
	if err != nil {
		t.Fatal(err)
	}
	addTestDocumentSegment(t, ctx, changed, "new", []float32{2, 1})

	beforeGenerations := directoryEntryNames(t, storage.NewLayout(root).Generations)
	beforeSegments := directoryEntryNames(t, storage.NewLayout(root).Segments)
	if _, err := ExportTo(ctx, root, changed, ExportOptions{ExpectedGeneration: &first}); !errors.Is(err, ErrImmutableConfigMismatch) {
		t.Fatalf("ExportTo() error = %v, want ErrImmutableConfigMismatch", err)
	}
	afterGenerations := directoryEntryNames(t, storage.NewLayout(root).Generations)
	afterSegments := directoryEntryNames(t, storage.NewLayout(root).Segments)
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
	if current != first {
		t.Fatalf("CURRENT generation = %d, want %d", current.ID, first.ID)
	}
}

func TestExportRejectsPipelineAndPersistenceModeChanges(t *testing.T) {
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
		first, err := ExportTo(ctx, root, semanticService.Index(), ExportOptions{Pipeline: testPipeline(t, semanticService), ExpectedGeneration: &Generation{}})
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
		if _, err := CommitAndExportTo(ctx, root, changedService.Index(), ExportOptions{Pipeline: testPipeline(t, changedService), ExpectedGeneration: &first}); !errors.Is(err, ErrImmutableConfigMismatch) {
			t.Fatalf("CommitAndExportTo() error = %v, want ErrImmutableConfigMismatch", err)
		}
	})

	t.Run("model backed to raw", func(t *testing.T) {
		root := t.TempDir()
		first, err := ExportTo(ctx, root, semanticService.Index(), ExportOptions{Pipeline: testPipeline(t, semanticService), ExpectedGeneration: &Generation{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ExportTo(ctx, root, serviceIndexCopy(t, ctx, semanticService), ExportOptions{ExpectedGeneration: &first}); !errors.Is(err, ErrPersistenceModeMismatch) {
			t.Fatalf("ExportTo() error = %v, want ErrPersistenceModeMismatch", err)
		}
	})

	t.Run("raw to model backed", func(t *testing.T) {
		root := t.TempDir()
		first, err := ExportTo(ctx, root, serviceIndexCopy(t, ctx, semanticService), ExportOptions{ExpectedGeneration: &Generation{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := CommitAndExportTo(ctx, root, semanticService.Index(), ExportOptions{Pipeline: testPipeline(t, semanticService), ExpectedGeneration: &first}); !errors.Is(err, ErrPersistenceModeMismatch) {
			t.Fatalf("CommitAndExportTo() error = %v, want ErrPersistenceModeMismatch", err)
		}
	})
}

func serviceIndexCopy(t *testing.T, ctx context.Context, semanticService *service.Service) *index.Index {
	t.Helper()
	indexMetadata, segmentIndexes, err := semanticService.Index().CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := index.Restore(ctx, indexMetadata, segmentIndexes)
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

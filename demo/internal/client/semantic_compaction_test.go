package client

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/demo/internal/config"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func TestRunSemanticCompactionSavesThenVerifiesAndPrunesOnSkippedRun(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "semantic")
	semanticService := newCompactionTestService(t, root)
	addCompactionTestDocument(t, semanticService, "one", "first")
	if err := semanticService.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	addCompactionTestDocument(t, semanticService, "two", "second")
	if err := semanticService.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := semanticService.Statistics().Segments; got != 2 {
		t.Fatalf("segments before save = %d, want 2", got)
	}

	generation := semanticService.Statistics().Storage.Generation
	runtimeState := &semanticRuntime{
		service:        semanticService,
		loadedFromDisk: true,
		openOptions:    service.OpenOptions{Path: root, Limits: index.DefaultLimits()},
		compaction: config.SemanticCompactionConfig{
			Enabled: true,
			Prune:   false,
		},
	}

	report, err := runSemanticCompaction(
		ctx,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		runtimeState,
	)
	if err != nil {
		t.Fatalf("runSemanticCompaction() error = %v", err)
	}
	if got := semanticService.Statistics().Segments; got != 1 {
		t.Fatalf("segments after compaction = %d, want 1", got)
	}
	if report.generation.ID != generation.ID+1 {
		t.Fatalf("generation = %d, want %d", report.generation.ID, generation.ID+1)
	}
	if report.pruneResult.RemovedGenerations != 0 || report.pruneResult.RemovedSegmentObjects != 0 {
		t.Fatalf("prune result = %+v, want no pruning during safe compaction", report.pruneResult)
	}

	entries, err := os.ReadDir(filepath.Join(root, "objects", "segments"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 3 {
		t.Fatalf("persisted segment objects = %d, want 3 before verified pruning", len(entries))
	}

	runtimeState.compaction.Prune = true
	second, err := runSemanticCompaction(
		ctx,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		runtimeState,
	)
	if err != nil {
		t.Fatalf("second runSemanticCompaction() error = %v", err)
	}
	if !second.skipped {
		t.Fatal("second runSemanticCompaction() did not skip compacted index")
	}
	if second.generation != report.generation {
		t.Fatalf("second generation = %+v, want unchanged %+v", second.generation, report.generation)
	}
	if second.pruneResult.RemovedGenerations != 3 || second.pruneResult.RemovedSegmentObjects != 2 {
		t.Fatalf("prune result = %+v, want three generations and two segment objects removed", second.pruneResult)
	}
	entries, err = os.ReadDir(filepath.Join(root, "objects", "segments"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("persisted segment objects = %d, want 1 after verified pruning", len(entries))
	}
}

func TestVerifySemanticGenerationRejectsUnexpectedGeneration(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "semantic")
	semanticService := newCompactionTestService(t, root)
	addCompactionTestDocument(t, semanticService, "one", "first")
	if err := semanticService.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	generation := semanticService.Statistics().Storage.Generation

	err := verifySemanticGeneration(
		ctx,
		root,
		index.Generation{ID: generation.ID + 1},
		semanticService.Statistics().Statistics,
		index.OpenOptions{Limits: index.DefaultLimits()},
	)
	if err == nil {
		t.Fatal("verifySemanticGeneration() error = nil, want generation mismatch")
	}
}

func TestSemanticIndexIsCompacted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		stats index.Statistics
		want  bool
	}{
		{name: "empty", stats: index.Statistics{}, want: true},
		{name: "one clean segment", stats: index.Statistics{Segments: 1}, want: true},
		{name: "one stale segment", stats: index.Statistics{Segments: 1, StaleVectors: 1}},
		{name: "multiple segments", stats: index.Statistics{Segments: 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := semanticIndexIsCompacted(tt.stats); got != tt.want {
				t.Fatalf("semanticIndexIsCompacted(%+v) = %v, want %v", tt.stats, got, tt.want)
			}
		})
	}
}

func newCompactionTestService(t *testing.T, root string) *service.Service {
	t.Helper()
	client := compactionTestClient(t)
	cfg, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	cfg.Persistence = &service.PersistenceConfig{Path: root}
	svc, err := service.New(t.Context(), client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func compactionTestClient(t *testing.T) embedding.Client {
	t.Helper()
	client, err := embedding.NewClient(embedding.Model{
		ID: "compaction-test", Revision: "v1", Dimensions: 2, ContextTokens: 32,
	}, func(_ context.Context, texts []string) ([][]float32, error) {
		vectors := make([][]float32, len(texts))
		for i, text := range texts {
			if text == "first" {
				vectors[i] = []float32{1, 1}
			} else {
				vectors[i] = []float32{2, 1}
			}
		}
		return vectors, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestPolicyMaintenanceRetentionAndRecovery(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	s := semanticRuntime{service: newCompactionTestService(t, root), client: compactionTestClient(t), openOptions: service.OpenOptions{Path: root}, compaction: config.SemanticCompactionConfig{Mode: "policy", Enabled: true, Prune: true, MergeSegmentThreshold: 3, RetainGenerations: 2}}
	for _, id := range []string{"a", "b", "c"} {
		addCompactionTestDocument(t, s.service, id, id)
		if err := s.service.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	first := s.service.Statistics().Storage.Generation
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r, err := runSemanticCompaction(ctx, log, &s)
	if err != nil || r.skipped || s.service.Statistics().Segments != 2 || r.pruneResult.RemovedGenerations != 3 || r.generation.ID != first.ID+1 {
		t.Fatalf("partial: %+v %v", r, err)
	}
	second := r.generation
	r, err = runSemanticCompaction(ctx, log, &s)
	if err != nil || !r.skipped || r.generation != second {
		t.Fatalf("skip: %+v %v", r, err)
	}
	// A different valid CURRENT must fail verification even on a policy skip.
	other := t.TempDir()
	newCompactionTestService(t, other)
	s.openOptions.Path = other
	if skipped, err := runSemanticCompaction(ctx, log, &s); err == nil || !skipped.skipped {
		t.Fatalf("unverified skip: %+v %v", skipped, err)
	}
	s.openOptions.Path = root
	// Recovery must use disk CURRENT even if the old handle is stale.
	s.service = newCompactionTestService(t, t.TempDir())
	old := s.service
	err = s.resolveSaveError(ctx, index.ErrIndeterminate)
	if !errors.Is(err, index.ErrIndeterminate) || s.service == nil || s.service == old || s.service.Statistics().Storage.Generation != second || s.service.Statistics().Segments != 2 {
		t.Fatalf("reload: %v", err)
	}
	s.openOptions.Path = t.TempDir()
	err = s.resolveSaveError(ctx, index.ErrIndeterminate)
	if !errors.Is(err, index.ErrIndeterminate) || s.service != nil {
		t.Fatalf("failed reload: %v", err)
	}
}

func addCompactionTestDocument(t *testing.T, semanticService *service.Service, id, text string) {
	t.Helper()
	if err := semanticService.AddDocument(t.Context(), document.Document{
		ID: document.ID(id),
		Fields: map[string]document.FieldData{
			document.DefaultField: {Text: text},
		},
	}); err != nil {
		t.Fatal(err)
	}
}

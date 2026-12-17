package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/demo/internal/config"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func TestRunSemanticCompactionSavesThenVerifiesAndPrunesOnSkippedRun(t *testing.T) {
	ctx := t.Context()
	semanticService := newCompactionTestService(t)
	addCompactionTestDocument(t, semanticService, "one", "first")
	if err := semanticService.Commit(ctx, nil); err != nil {
		t.Fatal(err)
	}
	addCompactionTestDocument(t, semanticService, "two", "second")
	if err := semanticService.Commit(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if got := semanticService.Statistics().Segments; got != 2 {
		t.Fatalf("segments before save = %d, want 2", got)
	}

	root := filepath.Join(t.TempDir(), "semantic")
	generation, err := semanticpersist.SaveService(ctx, root, semanticService, semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &semanticpersist.Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}
	runtimeState := &semanticRuntime{
		service:           semanticService,
		generation:        generation,
		loadedFromDisk:    true,
		persistencePath:   root,
		persistence:       true,
		persistenceLimits: semanticpersist.DefaultLimits(),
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
	if report.compact.statsBefore.Segments != 2 || report.compact.statsAfter.Segments != 1 {
		t.Fatalf("segments before/after = %d/%d, want 2/1",
			report.compact.statsBefore.Segments, report.compact.statsAfter.Segments)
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
	if second.pruneResult.RemovedGenerations != 1 || second.pruneResult.RemovedSegmentObjects != 2 {
		t.Fatalf("prune result = %+v, want one generation and two segment objects removed", second.pruneResult)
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
	semanticService := newCompactionTestService(t)
	addCompactionTestDocument(t, semanticService, "one", "first")
	if err := semanticService.Commit(ctx, nil); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "semantic")
	generation, err := semanticpersist.SaveService(ctx, root, semanticService, semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &semanticpersist.Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = verifySemanticGeneration(
		ctx,
		root,
		semanticpersist.Generation{ID: generation.ID + 1},
		semanticService.Statistics(),
		semanticpersist.LoadOptions{Limits: semanticpersist.DefaultLimits()},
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

func newCompactionTestService(t *testing.T) *service.Service {
	t.Helper()
	client := compactionTestClient(t)
	cfg, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.New(client, cfg)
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
	s := semanticRuntime{service: newCompactionTestService(t), client: compactionTestClient(t), persistencePath: t.TempDir(), compaction: config.SemanticCompactionConfig{Mode: "policy", Enabled: true, Prune: true, MergeSegmentThreshold: 3, RetainGenerations: 2}}
	for _, id := range []string{"a", "b", "c"} {
		addCompactionTestDocument(t, s.service, id, id)
		if err := s.service.Commit(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	first, err := semanticpersist.SaveService(ctx, s.persistencePath, s.service, semanticpersist.SaveOptions{ExpectedCurrentGeneration: &s.generation})
	if err != nil {
		t.Fatal(err)
	}
	s.generation = first
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r, err := runSemanticCompaction(ctx, log, &s)
	if err != nil || r.skipped || s.service.Statistics().Segments != 2 || r.pruneResult.RemovedGenerations != 0 || s.generation.ID != first.ID+1 {
		t.Fatalf("partial: %+v %v", r, err)
	}
	second := s.generation
	r, err = runSemanticCompaction(ctx, log, &s)
	if err != nil || !r.skipped || s.generation != second || r.verifyDuration == 0 {
		t.Fatalf("skip: %+v %v", r, err)
	}
	// Simulate obsolete in-memory token; the recovery path must use disk CURRENT.
	s.generation = first
	old := s.service
	err = s.resolveSaveError(ctx, semanticpersist.ErrIndeterminate)
	if !errors.Is(err, semanticpersist.ErrIndeterminate) || s.generation != second || s.service == nil || s.service == old || s.service.Statistics().Segments != 2 {
		t.Fatalf("reload: %v", err)
	}
	s.persistencePath = t.TempDir()
	err = s.resolveSaveError(ctx, semanticpersist.ErrIndeterminate)
	if !errors.Is(err, semanticpersist.ErrIndeterminate) || s.generation.ID != 0 || s.service != nil {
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

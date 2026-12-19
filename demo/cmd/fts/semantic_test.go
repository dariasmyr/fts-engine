package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/demo/internal/config"
	"github.com/dariasmyr/fts-engine/demo/internal/domain/models"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func TestServiceAdapterSearchSemantic(t *testing.T) {
	t.Parallel()

	client, err := embedding.NewClient(embedding.Model{
		ID: "test", Revision: "v1", Dimensions: 2, ContextTokens: 512,
	}, func(_ context.Context, texts []string) ([][]float32, error) {
		vectors := make([][]float32, len(texts))
		for i, text := range texts {
			if text == "river hotel" {
				vectors[i] = []float32{1, 0}
			} else {
				vectors[i] = []float32{0, 1}
			}
		}
		return vectors, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	serviceConfig, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	semanticService, err := service.New(t.Context(), client, serviceConfig)
	if err != nil {
		t.Fatal(err)
	}
	if err := addSemanticDocument(t.Context(), semanticService, models.Document{
		ID: "hotel", DocumentBase: models.DocumentBase{Title: "river hotel"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := addSemanticDocument(t.Context(), semanticService, models.Document{
		ID: "ship", DocumentBase: models.DocumentBase{Title: "cargo ship"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	adapter := &serviceAdapter{
		semanticService: semanticService,
		semanticSearch:  service.SearchOptions{EfSearch: 1, CandidateChunks: 2},
	}
	result, err := adapter.SearchSemantic(t.Context(), "river hotel", 2)
	if err != nil {
		t.Fatalf("SearchSemantic() error = %v", err)
	}
	if len(result.ResultData) != 2 || result.ResultData[0].ID != "hotel" {
		t.Fatalf("SearchSemantic() results = %+v, want hotel first", result.ResultData)
	}
	if result.ResultData[0].Distance == nil {
		t.Fatal("SearchSemantic() did not project distance")
	}
	if result.Diagnostics == nil || result.Diagnostics.ExecutionStrategy != "hnsw" {
		t.Fatalf("SearchSemantic() diagnostics = %+v", result.Diagnostics)
	}
	if result.Diagnostics.ConfiguredEfSearch != 1 || result.Diagnostics.AppliedEfSearch != 2 ||
		result.Diagnostics.CandidateChunks != 2 || result.Diagnostics.IndexSearches != 1 {
		t.Fatalf("SearchSemantic() HNSW diagnostics = %+v", result.Diagnostics)
	}
}

func TestPopulateSemanticDocumentsCheckpointsAndResumes(t *testing.T) {
	t.Parallel()

	client, err := embedding.NewClient(embedding.Model{
		ID: "test", Revision: "v1", Dimensions: 2, ContextTokens: 512,
	}, func(_ context.Context, texts []string) ([][]float32, error) {
		vectors := make([][]float32, len(texts))
		for i := range vectors {
			vectors[i] = []float32{1, float32(i)}
		}
		return vectors, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "semantic")
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := config.SemanticConfig{
		Workers: 2, CheckpointDocuments: 2, MaxLiveVectors: 512,
		Build:       config.SemanticBuildConfig{MaxNeighbors: 4, EfConstruction: 16},
		Persistence: config.SemanticPersistenceConfig{Path: root, Enabled: true, LoadOnStart: true},
	}
	memory, err := newSemanticRuntime(t.Context(), log, cfg, client)
	if err != nil || memory.service.Statistics().Storage != nil {
		t.Fatalf("expected RAM fallback: %v", err)
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("RAM build touched disk: %v", err)
	}
	cfg.Persistence.SaveOnBuild = true
	runtimeState, err := newSemanticRuntime(t.Context(), log, cfg, client)
	if err != nil {
		t.Fatal(err)
	}
	documents := []models.Document{
		{ID: "one", DocumentBase: models.DocumentBase{Title: "one"}},
		{ID: "two", DocumentBase: models.DocumentBase{Title: "two"}},
		{ID: "three", DocumentBase: models.DocumentBase{Title: "three"}},
	}
	if err := populateSemanticDocuments(t.Context(), log, runtimeState, documents); err != nil {
		t.Fatal(err)
	}
	checkpoint := runtimeState.service.Statistics().Storage.Generation
	if checkpoint.ID != 3 {
		t.Fatalf("generation = %d, want 3", checkpoint.ID)
	}
	cfg.Persistence.LoadOnStart = false
	if _, err := newSemanticRuntime(t.Context(), log, cfg, client); !errors.Is(err, semanticpersist.ErrGenerationExists) {
		t.Fatalf("create over existing root: %v", err)
	}
	cfg.Persistence.LoadOnStart = true
	cfg.Persistence.SaveOnBuild = false
	reader, err := newSemanticRuntime(t.Context(), log, cfg, client)
	if err != nil {
		t.Fatal(err)
	}
	if err := populateSemanticDocuments(t.Context(), log, reader, documents); err != nil {
		t.Fatal(err)
	}
	documents = append(documents, models.Document{ID: "four", DocumentBase: models.DocumentBase{Title: "four"}})
	if err := populateSemanticDocuments(t.Context(), log, reader, documents); err == nil {
		t.Fatal("opened service accepted writes with save_on_build disabled")
	}
	if stats := reader.service.Statistics(); stats.Pending || stats.Storage.Generation != checkpoint {
		t.Fatalf("disabled save changed checkpoint: %+v", stats)
	}
	cfg.Persistence.SaveOnBuild = true
	resumed, err := newSemanticRuntime(t.Context(), log, cfg, client)
	if err != nil {
		t.Fatal(err)
	}
	if err := populateSemanticDocuments(t.Context(), log, resumed, documents); err != nil {
		t.Fatal(err)
	}
	if id := resumed.service.Statistics().Storage.Generation.ID; id != 4 {
		t.Fatalf("resumed generation = %d, want 4", id)
	}
	if stats := resumed.service.Statistics(); stats.Documents != 4 {
		t.Fatalf("documents = %d, want 4", stats.Documents)
	}
	// The first runtime still expects generation 3; generation 4 is on disk.
	err = populateSemanticDocuments(t.Context(), log, runtimeState, documents)
	if !errors.Is(err, semanticpersist.ErrStaleGeneration) {
		t.Fatalf("stale checkpoint: %v", err)
	}
	ids, err := runtimeState.service.DocumentIDs(t.Context())
	if got := runtimeState.service.Statistics().Storage.Generation; err != nil || len(ids) != 3 || got != checkpoint {
		t.Fatalf("failed checkpoint published: ids=%v generation=%d err=%v", ids, got.ID, err)
	}
	if err := os.WriteFile(filepath.Join(root, "CURRENT"), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := newSemanticRuntime(t.Context(), log, cfg, client); !errors.Is(err, semanticpersist.ErrCorrupt) {
		t.Fatalf("corrupt CURRENT: %v", err)
	}
}

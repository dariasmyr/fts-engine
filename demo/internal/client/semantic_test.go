package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/demo/internal/config"
	"github.com/dariasmyr/fts-engine/demo/internal/domain/models"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func TestOllamaModelDefaults(t *testing.T) {
	for _, tc := range []struct {
		name, model, yaml, document, query string
	}{
		{"Nomic", "nomic-embed-text:latest", "", "search_document: river", "search_query: hotel"},
		{"BGE", "bge-m3:latest", "", "river", "hotel"},
		{"empty document", "nomic-embed-text:latest", `document_prefix: ""`, "river", "search_query: hotel"},
		{"empty query", "nomic-embed-text:latest", `query_prefix: ""`, "search_document: river", "hotel"},
		{"both empty", "nomic-embed-text:latest", "document_prefix: \"\"\n    query_prefix: \"\"", "river", "hotel"},
		{"custom", "bge-m3:latest", "dimensions: 2\n    document_prefix: 'd: '\n    query_prefix: 'q: '", "d: river", "q: hotel"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := make(chan string, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/tags":
					io.WriteString(w, `{"models":[{"name":"`+tc.model+`","digest":"v1"}]}`)
				case "/api/show":
					io.WriteString(w, `{"model_info":{"general.architecture":"test","test.embedding_length":2,"test.context_length":512}}`)
				case "/api/embed":
					var req struct {
						Input      []string
						Truncate   bool
						Dimensions int
					}
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Input) != 1 || req.Truncate || req.Dimensions != 2 {
						t.Errorf("unexpected request: %+v, %v", req, err)
						http.Error(w, "bad request", http.StatusBadRequest)
						return
					}
					select {
					case inputs <- req.Input[0]:
					default:
						t.Error("unexpected extra Embed")
					}
					io.WriteString(w, `{"embeddings":[[1,0]]}`)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			path := filepath.Join(t.TempDir(), "config.yaml")
			data := "semantic:\n  enabled: true\n  persistence:\n    enabled: false\n  ollama:\n    base_url: " + server.URL + "\n    model: " + tc.model + "\n    " + tc.yaml
			if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, _, err := config.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			provider, err := connect(ctx, cfg.Semantic)
			if err != nil {
				t.Fatal(err)
			}
			state, err := newSemanticRuntime(ctx, slog.Default(), cfg.Semantic, provider)
			if err != nil {
				t.Fatal(err)
			}
			doc := models.Document{ID: "1", DocumentBase: models.DocumentBase{Title: "river"}}
			if err := addSemanticDocument(ctx, state.service, doc); err != nil {
				t.Fatal(err)
			}
			if err := state.service.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := state.service.Search(ctx, "hotel", service.SearchOptions{}); err != nil {
				t.Fatal(err)
			}
			if len(inputs) != 2 {
				t.Fatalf("got %d inputs, want 2", len(inputs))
			}
			if d, q := <-inputs, <-inputs; d != tc.document || q != tc.query {
				t.Fatalf("document=%q query=%q, want %q and %q", d, q, tc.document, tc.query)
			}
		})
	}
}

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
		semanticSearch:  service.SearchOptions{EfSearch: 1},
	}
	result, err := adapter.SearchSemantic(t.Context(), "river hotel", 2)
	if err != nil {
		t.Fatalf("SearchSemantic() error = %v", err)
	}
	if len(result.ResultData) != 1 || result.ResultData[0].ID != "hotel" {
		t.Fatalf("SearchSemantic() results = %+v, want only hotel at ef=1", result.ResultData)
	}
	if result.ResultData[0].Distance == nil {
		t.Fatal("SearchSemantic() did not project distance")
	}
	if result.Diagnostics == nil || result.Diagnostics.ExecutionStrategy != "hnsw" {
		t.Fatalf("SearchSemantic() diagnostics = %+v", result.Diagnostics)
	}
	if result.Diagnostics.ConfiguredEfSearch != 1 || result.Diagnostics.AppliedEfSearch != 1 ||
		result.Diagnostics.CandidateChunks != 1 || result.Diagnostics.IndexSearches != 1 {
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
	if _, err := newSemanticRuntime(t.Context(), log, cfg, client); !errors.Is(err, index.ErrGenerationExists) {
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
	if !errors.Is(err, index.ErrStaleGeneration) {
		t.Fatalf("stale checkpoint: %v", err)
	}
	ids, err := runtimeState.service.DocumentIDs(t.Context())
	if got := runtimeState.service.Statistics().Storage.Generation; err != nil || len(ids) != 4 || got != resumed.service.Statistics().Storage.Generation {
		t.Fatalf("stale writer did not reopen CURRENT: ids=%v generation=%d err=%v", ids, got.ID, err)
	}
	if err := os.WriteFile(filepath.Join(root, "CURRENT"), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := newSemanticRuntime(t.Context(), log, cfg, client); !errors.Is(err, index.ErrCorrupt) {
		t.Fatalf("corrupt CURRENT: %v", err)
	}
}

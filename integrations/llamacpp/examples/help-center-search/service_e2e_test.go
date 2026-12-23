package main

import (
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/tryemys/emys/v2/integrations/llamacpp"
	"github.com/tryemys/emys/v2/pkg/chunk"
	"github.com/tryemys/emys/v2/pkg/document"
	"github.com/tryemys/emys/v2/pkg/embedding"
	"github.com/tryemys/emys/v2/pkg/semantic/index"
	"github.com/tryemys/emys/v2/pkg/semantic/service"
)

func TestDocumentPipelineFromProviderToSearch(t *testing.T) {
	var requestsMu sync.Mutex
	inputs := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/direct/v1/models":
			w.Write([]byte(`{"data":[{"id":"test-model","meta":{"n_embd":2,"n_ctx":512}}]}`))
			return
		case "/v1/models", "/updated/v1/models":
			w.Write([]byte(`{"data":[
				{"id":"other","meta":{"n_embd":2,"n_ctx":512}},
				{"id":"test-model","meta":{"n_embd":2,"n_ctx":512}}
			]}`))
			return
		case "/direct/props", "/props", "/updated/props":
			commit := strings.Repeat("a", 40)
			if r.URL.Path == "/updated/props" {
				commit = strings.Repeat("b", 40)
			}
			json.NewEncoder(w).Encode(map[string]string{
				"model_alias": "test-model",
				"model_path":  "/cache/models--org--encoder/snapshots/" + commit + "/model.gguf",
			})
			return
		case "/direct/v1/embeddings", "/v1/embeddings":
		default:
			http.NotFound(w, r)
			return
		}
		var request struct {
			Model string   `json:"model"`
			Input []string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if request.Model != "test-model" {
			t.Errorf("unexpected route %q", request.Model)
		}
		requestsMu.Lock()
		for _, input := range request.Input {
			inputs[input]++
		}
		requestsMu.Unlock()

		vectors := make([][]float32, len(request.Input))
		for i, text := range request.Input {
			switch {
			case strings.Contains(strings.ToLower(text), "hotel"):
				vectors[i] = []float32{1, 0}
			default:
				vectors[i] = []float32{0, 1}
			}
		}
		var rows []map[string]any
		for i := len(vectors) - 1; i >= 0; i-- {
			rows = append(rows, map[string]any{"index": i, "embedding": vectors[i]})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": request.Model, "data": rows})
	}))
	defer server.Close()

	cfg := llamacpp.Config{
		BaseURL: server.URL + "/direct", Dimensions: 2,
		DocumentPrefix: "search_document: ", QueryPrefix: "search_query: ",
	}
	direct, err := llamacpp.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := createHelpIndex(t, direct)
	cfg.BaseURL, cfg.Model, cfg.Revision = server.URL, "other", direct.Model().Revision
	other, err := llamacpp.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Model, cfg.Revision = "test-model", ""
	router, err := llamacpp.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.BaseURL = server.URL + "/updated"
	updated, err := llamacpp.New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	checkRejectedIndex(t, path, updated)
	checkHelpIndex(t, path, router, other)

	requestsMu.Lock()
	defer requestsMu.Unlock()
	want := map[string]int{
		"search_document: A quiet hotel near a river.":        1,
		"search_document: Cargo shipping on European rivers.": 1,
		"search_query: hotel by a river":                      1,
	}
	if !maps.Equal(inputs, want) {
		t.Fatalf("provider inputs = %v, want %v", inputs, want)
	}
}

func createHelpIndex(t *testing.T, embeddingClient embedding.Client) string {
	t.Helper()
	config, err := service.DefaultConfig(embeddingClient.Model())
	if err != nil {
		t.Fatal(err)
	}
	config.Persistence = &service.PersistenceConfig{Path: t.TempDir()}
	config.Pipeline.Chunking = chunk.Config{
		TargetBytes: 64, MaxBytes: 96, OverlapBytes: 8,
	}
	svc, err := service.New(t.Context(), embeddingClient, config)
	if err != nil {
		t.Fatal(err)
	}

	docs := []document.Document{
		{ID: "hotel", Fields: map[string]document.FieldData{"body": {Text: "A quiet hotel near a river."}}},
		{ID: "shipping", Fields: map[string]document.FieldData{"body": {Text: "Cargo shipping on European rivers."}}},
	}
	if err := svc.AddDocuments(t.Context(), docs, 32); err != nil {
		t.Fatal(err)
	}
	if err := svc.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	return config.Persistence.Path
}

func checkRejectedIndex(t *testing.T, path string, other embedding.Client) {
	t.Helper()
	opts := service.OpenOptions{Path: path}
	wrong, err := service.Open(t.Context(), other, opts)
	if wrong != nil || !errors.Is(err, service.ErrModelServiceUnavailable) || !errors.Is(err, index.ErrImmutableConfigMismatch) {
		t.Fatalf("expected incompatible model rejection, got %v, %v", wrong, err)
	}
}

func checkHelpIndex(t *testing.T, path string, original, other embedding.Client) {
	t.Helper()
	checkRejectedIndex(t, path, other)
	svc, err := service.Open(t.Context(), original, service.OpenOptions{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	result, err := svc.Search(t.Context(), "hotel by a river", service.SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "hotel" {
		t.Fatalf("search hits = %+v, want hotel", result.Hits)
	}
}

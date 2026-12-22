package llamacpp

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

func TestUnversionedAliasNeedsExplicitRevision(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"data":[{"id":"encoder","meta":{"n_embd":768,"n_ctx":2048}}]}`))
	}))
	defer server.Close()
	cfg := Config{BaseURL: server.URL}
	if _, err := New(t.Context(), cfg); err == nil {
		t.Fatal("accepted an unversioned model")
	}
	cfg.Revision = "release-1"
	c, err := New(t.Context(), cfg)
	if err != nil || c.Model().Dimensions != 768 || c.Model().Revision != cfg.Revision {
		t.Fatalf("model discovery: %v, %v", c, err)
	}
	cfg.Dimensions = 256
	if _, err := New(t.Context(), cfg); err == nil {
		t.Fatal("accepted incompatible dimensions")
	}
}

func TestOrderingAndIdentity(t *testing.T) {
	alias := "test-encoder-" + strings.Repeat("a", 64)
	type row struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	}
	first, second := make([]float32, 3), make([]float32, 3)
	first[0], second[1] = 1, 1
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{
				{"id": alias, "meta": map[string]int{"n_embd": 3, "n_ctx": 512}},
			}})
			return
		}
		var req struct {
			Model string
			Input []string
		}
		if r.URL.Path != "/v1/embeddings" || json.NewDecoder(r.Body).Decode(&req) != nil || len(req.Input) != 2 || req.Model != alias {
			http.Error(w, "unexpected request", 400)
			return
		}
		rows := []row{{1, second}, {0, first}}
		switch req.Input[0] {
		case "duplicate":
			rows[1].Index = 1
		case "switched":
			req.Model += "-other"
		case "missing":
			rows = rows[:1]
		}
		json.NewEncoder(w).Encode(map[string]any{"model": req.Model, "data": rows})
	}))
	defer server.Close()
	cfg := Config{BaseURL: server.URL, Model: "test-encoder", Dimensions: 3, ContextTokens: 512, QueryPrefix: "q: "}
	wrong := cfg
	wrong.Model = "another-encoder"
	if _, err := New(t.Context(), wrong); err == nil || !strings.Contains(err.Error(), wrong.Model) {
		t.Fatalf("same dimensions but wrong model: %v", err)
	}
	wrong = cfg
	wrong.ContextTokens = 1024
	if _, err := New(t.Context(), wrong); err == nil || !strings.Contains(err.Error(), "context_tokens") {
		t.Fatalf("wrong sequence context: %v", err)
	}
	client, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	want := embedding.Model{ID: "llama.cpp/test-encoder", Revision: "sha256:" + strings.Repeat("a", 64), Dimensions: 3, ContextTokens: 512, QueryPrefix: "q: "}
	if client.Model() != want {
		t.Fatalf("model: %+v", client.Model())
	}
	got, err := client.Embed(t.Context(), []string{"a", "b"})
	if err != nil || got[0][0] != 1 || got[1][1] != 1 {
		t.Fatalf("misordered vectors: %v", err)
	}
	for _, mode := range []string{"duplicate", "switched", "missing"} {
		if _, err := client.Embed(t.Context(), []string{mode, "b"}); !errors.Is(err, embedding.ErrInvalidResult) {
			t.Errorf("%s: %v", mode, err)
		}
	}
}

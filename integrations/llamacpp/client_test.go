package llamacpp

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tryemys/emys/v2/pkg/embedding"
)

func TestNewInvalidBaseURL(t *testing.T) {
	for _, base := range []string{"localhost:8080", "ftp://localhost", "http://", "http://localhost?q=1", "http://localhost#x"} {
		t.Run(base, func(t *testing.T) {
			c, err := New(t.Context(), Config{BaseURL: base})
			if c != nil || err == nil || !strings.Contains(err.Error(), "HTTP(S) base URL") {
				t.Fatalf("expected invalid URL, got %v, %v", c, err)
			}
		})
	}
}

func TestNewSingleModel(t *testing.T) {
	alias := "test-encoder-" + strings.Repeat("a", 64)
	tests := []struct {
		name, id string
		cfg      Config
		wantErr  string
	}{
		{name: "plain", id: "encoder", cfg: Config{Revision: "release-1"}},
		{name: "blank revision", id: "encoder", cfg: Config{Revision: " "}, wantErr: "revision"},
		{name: "literal route", id: alias, cfg: Config{Model: alias, Revision: "release-2"}},
		{name: "no suffix stripping", id: alias, cfg: Config{Model: "test-encoder", Revision: "v1"}, wantErr: "not found"},
		{name: "wrong dimensions", id: "encoder", cfg: Config{Revision: "v1", Dimensions: 256}, wantErr: "dimensions"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.TrimSpace(tt.cfg.Revision) == "" {
					t.Error("discovery ran without a revision")
				}
				if r.Method != http.MethodGet || r.URL.Path != "/api/v1/models" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
				}
				w.Write([]byte(`{"data":[{"id":"` + tt.id + `","meta":{"n_embd":768,"n_ctx":2048}}]}`))
			}))
			defer server.Close()
			tt.cfg.BaseURL = server.URL + "/api/"
			c, err := New(t.Context(), tt.cfg)
			if tt.wantErr != "" {
				if c != nil || err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("expected %q, got %v, %v", tt.wantErr, c, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := embedding.Model{ID: "llama.cpp/" + tt.id, Revision: tt.cfg.Revision, Dimensions: 768, ContextTokens: 2048}
			if c.Model() != want {
				t.Fatalf("got %+v, want %+v", c.Model(), want)
			}
		})
	}
}

func TestOrderingAndIdentity(t *testing.T) {
	const alias = "test-encoder"
	type row struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	}
	first, second := make([]float32, 3), make([]float32, 3)
	first[0], second[1] = 1, 1
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{
				{"id": "other", "meta": map[string]int{"n_embd": 768, "n_ctx": 2048}},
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
		case "negative":
			rows[0].Index = -1
		case "out of range":
			rows[0].Index = len(rows)
		case "wrong width":
			rows[0].Embedding = second[:2]
		case "missing index":
			w.Write([]byte(`{"model":"` + alias + `","data":[{"embedding":[1,0,0]},{"index":1,"embedding":[0,1,0]}]}`))
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"model": req.Model, "data": rows})
	}))
	defer server.Close()
	cfg := Config{BaseURL: server.URL, Model: alias, Revision: "v1", Dimensions: 3, ContextTokens: 512, QueryPrefix: "q: "}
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
	want := embedding.Model{ID: "llama.cpp/test-encoder", Revision: "v1", Dimensions: 3, ContextTokens: 512, QueryPrefix: "q: "}
	if client.Model() != want {
		t.Fatalf("model: %+v", client.Model())
	}
	got, err := client.Embed(t.Context(), []string{"a", "b"})
	if err != nil || got[0][0] != 1 || got[1][1] != 1 {
		t.Fatalf("misordered vectors: %v", err)
	}
	for _, mode := range []string{"duplicate", "switched", "missing", "negative", "out of range", "wrong width", "missing index"} {
		if _, err := client.Embed(t.Context(), []string{mode, "b"}); !errors.Is(err, embedding.ErrInvalidResult) {
			t.Errorf("%s: %v", mode, err)
		}
	}
}

func TestSharedHTTPClientIsolation(t *testing.T) {
	const alias = "encoder-a"
	var gets, posts atomic.Int32
	bothStarted := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && r.URL.Path == "/v1/models" {
			gets.Add(1)
			w.Write([]byte(`{"data":[
				{"id":"` + alias + `","meta":{"n_embd":2,"n_ctx":512}},
				{"id":"encoder-b","meta":{"n_embd":2,"n_ctx":1024}}
			]}`))
			return
		}
		var req struct {
			Model string
			Input []string
		}
		if r.Method != "POST" || r.URL.Path != "/v1/embeddings" || json.NewDecoder(r.Body).Decode(&req) != nil {
			http.Error(w, "unexpected request", 400)
			return
		}
		// Neither batch can complete until both requests are in flight.
		if posts.Add(1) == 2 {
			close(bothStarted)
		}
		select {
		case <-bothStarted:
		case <-r.Context().Done():
			return
		}
		switch {
		case req.Model == alias && slices.Equal(req.Input, []string{"a1", "a2"}):
			w.Write([]byte(`{"model":"` + alias + `","data":[
				{"index":1,"embedding":[2,0]},{"index":0,"embedding":[1,0]}]}`))
		case req.Model == "encoder-b" && slices.Equal(req.Input, []string{"b1", "b2"}):
			w.Write([]byte(`{"model":"encoder-b","data":[
				{"index":1,"embedding":[0,2]},{"index":0,"embedding":[0,1]}]}`))
		case req.Model == alias && slices.Equal(req.Input, []string{"offline"}):
			http.Error(w, "model unavailable", http.StatusServiceUnavailable)
		default:
			t.Errorf("unexpected batch for route %q", req.Model)
			http.Error(w, "unexpected batch", 400)
		}
	}))
	defer server.Close()
	shared := server.Client()
	shared.Timeout = 5 * time.Second
	ctx := t.Context()
	cfg := Config{BaseURL: server.URL, HTTPClient: shared, Model: alias, Revision: "v1"}
	a, err := New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Model, cfg.Revision, cfg.QueryPrefix = "encoder-b", "v2", "query: "
	b, err := New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := a.Embed(ctx, nil); err != nil || rows == nil || len(rows) != 0 || posts.Load() != 0 {
		t.Fatalf("empty batch: rows=%v err=%v posts=%d", rows, err, posts.Load())
	}
	var wg sync.WaitGroup
	for i, c := range []embedding.Client{a, b} {
		wg.Go(func() {
			input := [][]string{{"a1", "a2"}, {"b1", "b2"}}[i]
			rows, err := c.Embed(ctx, input)
			if err != nil || len(rows) != 2 || rows[0][i] != 1 || rows[1][i] != 2 {
				t.Errorf("client %d: incorrect batch or ordering: %v", i, err)
			}
		})
	}
	wg.Wait()
	if _, err := a.Embed(ctx, []string{"offline"}); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected unavailable model, got %v", err)
	}
	wantA := embedding.Model{ID: "llama.cpp/encoder-a", Revision: "v1", Dimensions: 2, ContextTokens: 512}
	wantB := embedding.Model{ID: "llama.cpp/encoder-b", Revision: "v2", Dimensions: 2, ContextTokens: 1024, QueryPrefix: "query: "}
	if a.Model() != wantA || b.Model() != wantB {
		t.Fatalf("model bindings changed: %+v, %+v", a.Model(), b.Model())
	}
	if gets.Load() != 2 || posts.Load() != 3 {
		t.Fatalf("expected two discoveries and three batches, got %d GET, %d POST", gets.Load(), posts.Load())
	}
}

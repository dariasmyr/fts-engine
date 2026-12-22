package client

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/dariasmyr/fts-engine/demo/internal/config"
	"github.com/dariasmyr/fts-engine/demo/internal/corpus"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func writeDump(t *testing.T, path string, titles ...string) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := gzip.NewWriter(f)
	fmt.Fprint(w, "<feed>")
	for _, title := range titles {
		fmt.Fprintf(w, "<doc><title>%s</title><url>https://example.org/%s</url><abstract>Visit %s city.</abstract></doc>", title, title, title)
	}
	fmt.Fprint(w, "<doc><title></title></doc></feed>")
	if err := errors.Join(w.Close(), f.Close()); err != nil {
		t.Fatal(err)
	}
}

func workflowConfig(t *testing.T) *config.Config {
	t.Helper()
	root := t.TempDir()
	path := filepath.Join(root, "config.yaml")
	if err := os.WriteFile(path, []byte("fts:\n  filter: none\n"), 0600); err != nil {
		t.Fatal(err)
	}
	c, _, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	c.DumpPath = filepath.Join(root, "wiki.gz")
	c.DocumentsPath = filepath.Join(root, "documents.jsonl")
	c.FTS.Persistence.Path = filepath.Join(root, "fts")
	c.Semantic.Persistence.Path = filepath.Join(root, "semantic")
	c.Semantic.LlamaURL = "http://127.0.0.1:1"
	c.Semantic.CheckpointDocuments = 2
	writeDump(t, c.DumpPath, "London", "Paris", "Rome")
	return c
}

func TestSearchWithoutDump(t *testing.T) {
	for _, format := range []string{"snapshot", "segment"} {
		t.Run(format, func(t *testing.T) {
			cfg := workflowConfig(t)
			cfg.FTS.Persistence.Format = format
			ctx, log := t.Context(), slog.Default()
			if _, _, err := openSearch(ctx, log, cfg); err == nil || !strings.Contains(err.Error(), "prepare") {
				t.Fatalf("missing corpus: %v", err)
			}
			if err := Prepare(ctx, log, cfg); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(cfg.DumpPath, cfg.DumpPath+".away"); err != nil {
				t.Fatal(err)
			}
			engine, docs, err := openSearch(ctx, log, cfg)
			if err != nil || len(docs) != 3 || engine.SemanticEnabled() {
				t.Fatalf("open: %v documents=%d", err, len(docs))
			}
			result, err := engine.SearchText(ctx, "London", 10)
			if err != nil || len(result.ResultData) != 1 {
				t.Fatalf("syntax: %+v %v", result, err)
			}
			doc := docs[result.ResultData[0].ID]
			if doc.Title != "London" || doc.URL != "https://example.org/London" || doc.Abstract != "Visit London city." {
				t.Fatalf("wrong display document: %+v", doc)
			}
			plain, err := engine.SearchTerm(ctx, "London", 10)
			if err != nil || len(plain.ResultData) != 1 || plain.ResultData[0].ID != doc.ID {
				t.Fatalf("plain: %+v %v", plain, err)
			}
			if err := os.WriteFile(cfg.DocumentsPath, []byte(`{"id":"other","title":"London"}`), 0600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := openSearch(ctx, log, cfg); err == nil {
				t.Fatal("accepted substituted documents")
			}
			if err := os.Rename(cfg.DumpPath+".away", cfg.DumpPath); err != nil {
				t.Fatal(err)
			}
			if err := Prepare(ctx, log, cfg); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(cfg.FTS.Persistence.Path, "index.fidx"), []byte("wrong"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := openSearch(ctx, log, cfg); err == nil || !strings.Contains(err.Error(), "lexical files changed") {
				t.Fatalf("lexical substitution: %v", err)
			}
		})
	}
}

func TestResumeAndReopen(t *testing.T) {
	cfg := workflowConfig(t)
	ctx, log := t.Context(), slog.Default()
	var documents, queries, revision atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			fmt.Fprintf(w, `{"data":[{"id":"encoder-%064x","meta":{"n_embd":2,"n_ctx":512}}]}`, revision.Load())
		case "/v1/embeddings":
			var body struct {
				Input []string
				Model string
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Input) == 0 {
				t.Errorf("bad embed: %+v %v", body, err)
				http.Error(w, "bad input", 400)
				return
			}
			if body.Input[0] == "city" {
				queries.Add(1)
			} else if documents.Add(int32(len(body.Input))) == 3 {
				http.Error(w, "interrupted", 503)
				return
			}
			rows := make([]map[string]any, len(body.Input))
			for i := range rows {
				rows[i] = map[string]any{"index": i, "embedding": []float32{1, 0}}
			}
			json.NewEncoder(w).Encode(map[string]any{"model": body.Model, "data": rows})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	cfg.Semantic.Enabled = true
	cfg.Semantic.LlamaURL = server.URL
	cfg.Semantic.Chunking = &config.ChunkingConfig{TargetBytes: 120, MaxBytes: 150, OverlapBytes: 20}
	if err := Prepare(ctx, log, cfg); err == nil || documents.Load() != 3 {
		t.Fatalf("expected provider interruption: %v calls=%d", err, documents.Load())
	}
	if _, _, err := openSearch(ctx, log, cfg); err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("partial search: %v", err)
	}
	legacy := *cfg
	legacy.FTS.Persistence.Path += "-migrated"
	legacy.DocumentsPath += "-migrated"
	legacy.Semantic.Persistence.SaveOnBuild = false
	if err := Prepare(ctx, log, &legacy); err == nil || !strings.Contains(err.Error(), "legacy semantic IDs") {
		t.Fatalf("partial legacy import: %v", err)
	}
	writeDump(t, cfg.DumpPath, "London", "Paris", "Tokyo")
	if err := Prepare(ctx, log, cfg); err == nil || documents.Load() != 3 {
		t.Fatalf("accepted modified source: %v", err)
	}
	writeDump(t, cfg.DumpPath, "London", "Paris", "Rome")
	if err := Prepare(ctx, log, cfg); err != nil || documents.Load() != 4 {
		t.Fatalf("resume: %v calls=%d", err, documents.Load())
	}
	changed := *cfg
	changed.Semantic.Chunking = &config.ChunkingConfig{TargetBytes: 150, MaxBytes: 180}
	if err := Prepare(ctx, log, &changed); err == nil || !strings.Contains(err.Error(), "chunking") {
		t.Fatalf("changed chunking: %v", err)
	}
	cfg.Semantic.Chunking = nil // A reopen must use the persisted byte window.
	state, err := corpus.ReadState(cfg.DocumentsPath)
	if err != nil || !state.Ready || state.Generation.ID != 3 {
		t.Fatalf("publication: %+v %v", state, err)
	}
	if err := os.Remove(cfg.DocumentsPath); err != nil {
		t.Fatal(err)
	}
	if err := Prepare(ctx, log, cfg); err != nil || documents.Load() != 4 {
		t.Fatalf("restore display file: %v", err)
	}
	if err := Prepare(ctx, log, &legacy); err != nil || documents.Load() != 4 {
		t.Fatalf("complete legacy import: %v", err)
	}
	if err := os.Remove(cfg.DumpPath); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		engine, _, err := openSearch(ctx, log, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := engine.SearchSemantic(ctx, "city", 2); err != nil {
			t.Fatal(err)
		}
	}
	info, err := index.Inspect(ctx, cfg.Semantic.Persistence.Path, index.Limits{})
	if err != nil || info.Generation != state.Generation || documents.Load() != 4 || queries.Load() != 2 {
		t.Fatalf("reopen: %v generation=%d doc=%d query=%d", err, info.Generation.ID, documents.Load(), queries.Load())
	}
	if info.Pipeline.Chunking.MaxBytes != 150 || info.Pipeline.Model.ContextTokens != 512 {
		t.Fatalf("unexpected pipeline: %+v", info.Pipeline)
	}
	wrong := state
	wrong.Generation.ManifestHash[0] ^= 1
	if err := wrong.Save(cfg.DocumentsPath); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openSearch(ctx, log, cfg); err == nil || !strings.Contains(err.Error(), "generation") {
		t.Fatalf("same-generation substitution: %v", err)
	}
	if err := state.Save(cfg.DocumentsPath); err != nil {
		t.Fatal(err)
	}
	revision.Add(1)
	if _, _, err := openSearch(ctx, log, cfg); err == nil || !strings.Contains(err.Error(), "revision") {
		t.Fatalf("revision mismatch: %v", err)
	}
	server.Close()
	if _, _, err := openSearch(ctx, log, cfg); err == nil || !strings.Contains(err.Error(), "llama.cpp") {
		t.Fatalf("unavailable provider: %v", err)
	}
	cfg.Semantic.Enabled = false
	if _, _, err := openSearch(ctx, log, cfg); err != nil {
		t.Fatalf("lexical fallback without llama-server: %v", err)
	}
}

func TestPrepareRejectsIncompleteData(t *testing.T) {
	cfg := workflowConfig(t)
	log := slog.Default()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Prepare(ctx, log, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
	writeDump(t, cfg.DumpPath)
	if err := Prepare(t.Context(), log, cfg); err == nil {
		t.Fatal("empty corpus accepted")
	}
	writeDump(t, cfg.DumpPath, "Paris")
	if err := Prepare(t.Context(), log, cfg); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(cfg.DocumentsPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(cfg.DocumentsPath, 0700); err != nil {
		t.Fatal(err)
	}
	if err := Prepare(t.Context(), log, cfg); err == nil {
		t.Fatal("publication over directory succeeded")
	}
	if s, err := corpus.ReadState(cfg.DocumentsPath); err != nil || s.Ready {
		t.Fatalf("wrong ready state after failed write: %+v %v", s, err)
	}
}

package service_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestServiceOpenRejectsInvalidArguments(t *testing.T) {
	client := persistentTestClient(t, "v1")
	tests := []struct {
		name   string
		ctx    context.Context
		root   string
		client embedding.Client
		want   error
	}{
		{name: "nil context", root: t.TempDir(), client: client, want: vector.ErrNilContext},
		{name: "empty root", ctx: t.Context(), client: client, want: semanticpersist.ErrCorrupt},

		{name: "invalid client model", ctx: t.Context(), root: t.TempDir(), client: invalidPersistenceClient{}, want: service.ErrModelServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := service.Open(tt.ctx, tt.client, service.OpenOptions{Path: tt.root}); !errors.Is(err, tt.want) {
				t.Fatalf("Open() error = %v, want %v", err, tt.want)
			}
		})
	}
}

type invalidPersistenceClient struct{}

func (invalidPersistenceClient) Model() embedding.Model { return embedding.Model{} }

func (invalidPersistenceClient) Embed(context.Context, []string) ([][]float32, error) {
	return nil, nil
}

func TestServiceCompactRestoresModel(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	client := persistentTestClient(t, "v1")
	cfg := persistentTestConfig(t, client)
	cfg.Index.Representation = vector.Int8
	cfg.Persistence = &service.PersistenceConfig{Path: root}
	svc, err := service.New(ctx, client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var gen semanticpersist.Generation
	for _, id := range []string{"alpha", "beta"} {
		if err := svc.AddDocument(ctx, testDocument(id, id)); err != nil {
			t.Fatal(err)
		}
		err = svc.Commit(ctx)
		gen = svc.Statistics().Storage.Generation
		if err != nil {
			t.Fatal(err)
		}
		// Resume the next batch from the checkpoint, just as the demo does.
		loaded, err := service.Open(ctx, client, service.OpenOptions{Path: root, Representation: vector.Int8})
		if err != nil {
			t.Fatal(err)
		}
		svc = loaded
	}
	opts := index.CompactOptions{Policy: &index.CompactionPolicy{MergeSegmentThreshold: 2}}
	result, err := svc.Compact(ctx, opts)
	next := svc.Statistics().Storage.Generation
	if err != nil || !result.Changed || next.ID != gen.ID+1 {
		t.Fatalf("compact: %v %v", result, err)
	}
	loaded, err := service.Open(ctx, client, service.OpenOptions{Path: root})
	if err != nil || loaded.Statistics().Segments != 1 || loaded.Statistics().Storage.Generation != next {
		t.Fatalf("reload: %v", err)
	}
	assertSearchHit(t, loaded, "alpha", "alpha")
	skip, err := svc.Compact(ctx, opts)
	if err != nil || skip.Changed || svc.Statistics().Storage.Generation != next {
		t.Fatalf("skip: %v %v", skip, err)
	}
}

func TestServiceRejectsPipelineOverrideBeforeCreate(t *testing.T) {
	client := persistentTestClient(t, "v1")
	root := filepath.Join(t.TempDir(), "index")
	cfg := persistentTestConfig(t, client)
	cfg.Persistence = &service.PersistenceConfig{Path: root}
	cfg.Pipeline.Model.Revision = "other"
	if _, err := service.New(t.Context(), client, cfg); !errors.Is(err, service.ErrInvalidConfig) {
		t.Fatal(err)
	}
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestServiceOpenRestoresSavedConfig(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, client)
	config.Pipeline.Chunking = chunk.Config{TargetBytes: 32, MaxBytes: 48, OverlapBytes: 4}
	config.Persistence = &service.PersistenceConfig{Path: root}
	semanticService, err := service.New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	loaded, err := service.Open(ctx, client, service.OpenOptions{Path: root})
	if err != nil {
		t.Fatalf("Open(): %v", err)
	}
	if loaded == nil {
		t.Fatal("Open() returned nil service")
	}
	loadedConfig, err := semanticpersist.Inspect(ctx, root, semanticpersist.Limits{})
	if err != nil || loadedConfig.Pipeline != config.Pipeline || loadedConfig.IndexConfig != config.Index {
		t.Fatalf("loaded config = %+v, want saved %+v", loadedConfig, config)
	}

	_, err = service.Open(ctx, persistentTestClient(t, "v2"), service.OpenOptions{Path: root})
	if !errors.Is(err, service.ErrModelServiceUnavailable) {
		t.Fatalf("Open() mismatch error = %v, want service.ErrModelServiceUnavailable", err)
	}
}

func TestServiceOpenRoundTripsUnicodeMetadata(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, client)
	config.Persistence = &service.PersistenceConfig{Path: root}
	semanticService, err := service.New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}
	doc := document.Document{
		ID: "документ",
		Fields: map[string]document.FieldData{
			"заголовок": {Text: "привет"},
		},
	}
	if err := semanticService.AddDocument(ctx, doc); err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	loaded, err := service.Open(ctx, client, service.OpenOptions{Path: root})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := semanticpersist.Open(ctx, root, semanticpersist.OpenOptions{})
	if err != nil || raw.Status().Generation != loaded.Statistics().Storage.Generation {
		t.Fatal(err)
	}
	indexMetadata, err := raw.Index().Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(indexMetadata.Segments) != 1 {
		t.Fatalf("loaded segments = %d, want 1", len(indexMetadata.Segments))
	}
	if len(indexMetadata.Segments[0].Rows) != 1 {
		t.Fatalf("loaded rows = %d, want 1", len(indexMetadata.Segments[0].Rows))
	}
	ref := indexMetadata.Segments[0].Rows[0].Chunk
	if ref.DocID != doc.ID || ref.Field != "заголовок" || ref.ID != "заголовок/chunk-000000" {
		t.Fatalf("loaded ref = %+v", ref)
	}
}

func TestServiceOpenChecksModelBeforeSegmentObjects(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, client)
	config.Persistence = &service.PersistenceConfig{Path: root}
	semanticService, err := service.New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := semanticService.AddDocument(ctx, testDocument("alpha", "alpha")); err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	var vectorsPath string
	err = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Name() == "vectors.bin" {
			vectorsPath = path
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if vectorsPath == "" {
		t.Fatal("vectors.bin not found")
	}
	if err := os.WriteFile(vectorsPath, []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := service.Open(ctx, persistentTestClient(t, "v2"), service.OpenOptions{Path: root}); !errors.Is(err, service.ErrModelServiceUnavailable) {
		t.Fatalf("Open() mismatch error = %v, want service.ErrModelServiceUnavailable", err)
	}
	if _, err := service.Open(ctx, client, service.OpenOptions{Path: root}); !errors.Is(err, semanticpersist.ErrCorrupt) {
		t.Fatalf("Open() segment error = %v, want ErrCorrupt", err)
	}
}

func TestServiceOpenChecksMetadataBeforeModel(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, client)
	config.Persistence = &service.PersistenceConfig{Path: root}
	semanticService, err := service.New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	var sstaPath string
	err = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Name() == "index-metadata.bin" {
			sstaPath = path
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if sstaPath == "" {
		t.Fatal("index-metadata.bin not found")
	}
	if err := os.WriteFile(sstaPath, []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := service.Open(ctx, persistentTestClient(t, "v2"), service.OpenOptions{Path: root}); !errors.Is(err, semanticpersist.ErrCorrupt) {
		t.Fatalf("Open() error = %v, want ErrCorrupt", err)
	}
}

func TestServiceOpenRejectsRawIndexGeneration(t *testing.T) {
	client := persistentTestClient(t, "v1")
	root := t.TempDir()
	if _, err := semanticpersist.Create(t.Context(), root, persistentTestConfig(t, client).Index, semanticpersist.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Open(t.Context(), client, service.OpenOptions{Path: root}); !errors.Is(err, service.ErrModelServiceUnavailable) {
		t.Fatal(err)
	}
}

func TestServiceOpenPreservesCancellationAndPersistenceLimits(t *testing.T) {
	client := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, client)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := service.Open(ctx, client, service.OpenOptions{Path: t.TempDir()}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Open() error = %v, want context canceled", err)
	}

	root := t.TempDir()
	config.Persistence = &service.PersistenceConfig{Path: root}
	semanticService, err := service.New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	limits := semanticpersist.DefaultLimits()
	limits.MaxDimensions = 1
	_, err = service.Open(t.Context(), client, service.OpenOptions{Path: root, Limits: limits})
	if !errors.Is(err, semanticpersist.ErrLimitExceeded) {
		t.Fatalf("Open() limit error = %v, want ErrLimitExceeded", err)
	}
}

func persistentTestClient(t *testing.T, revision string) embedding.Client {
	t.Helper()
	client, err := embedding.NewClient(embedding.Model{
		ID: "persistent-test", Revision: revision, Dimensions: 2, ContextTokens: 512,
	}, func(_ context.Context, texts []string) ([][]float32, error) {
		vectors := make([][]float32, len(texts))
		for i, text := range texts {
			switch {
			case strings.Contains(text, "alpha"):
				vectors[i] = []float32{1, 0}
			case strings.Contains(text, "beta"):
				vectors[i] = []float32{0, 1}
			default:
				vectors[i] = []float32{1, 1}
			}
		}
		return vectors, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func persistentTestConfig(t *testing.T, client embedding.Client) service.Config {
	t.Helper()
	config, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	return config
}

func testDocument(id, text string) document.Document {
	return document.Document{
		ID: document.ID(id),
		Fields: map[string]document.FieldData{
			document.DefaultField: {Text: text},
		},
	}
}

func assertSearchHit(t *testing.T, semanticService *service.Service, query string, want document.ID) {
	t.Helper()
	result, err := semanticService.Search(t.Context(), query, service.SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != want {
		t.Fatalf("Search(%q) hits = %+v, want %q", query, result.Hits, want)
	}
}

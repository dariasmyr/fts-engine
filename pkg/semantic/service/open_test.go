package service_test

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tryemys/emys/v2/pkg/chunk"
	"github.com/tryemys/emys/v2/pkg/document"
	"github.com/tryemys/emys/v2/pkg/embedding"
	"github.com/tryemys/emys/v2/pkg/semantic/index"
	"github.com/tryemys/emys/v2/pkg/semantic/service"
	"github.com/tryemys/emys/v2/pkg/vector"
)

func TestModelSearchLifecycle(t *testing.T) {
	for _, tc := range []struct {
		name        string
		disk        bool
		build, load vector.Representation
	}{
		{"memory-float32", false, vector.Float32, vector.Float32},
		{"memory-int8", false, vector.Int8, vector.Int8},
		{"float32-to-int8", true, vector.Float32, vector.Int8},
		{"int8-to-float32", true, vector.Int8, vector.Float32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			client := persistentTestClient(t, "v1")
			cfg := persistentTestConfig(t, client)
			cfg.Index.Representation = tc.build
			if tc.disk {
				cfg.Persistence = &service.PersistenceConfig{Path: t.TempDir()}
			}
			svc, err := service.New(ctx, client, cfg)
			if err != nil {
				t.Fatal(err)
			}
			check := func(want document.ID, pending bool) {
				t.Helper()
				stats := svc.Statistics()
				if stats.Pending != pending || (stats.Storage != nil) != tc.disk {
					t.Fatal(stats)
				}
				got, err := svc.Search(ctx, "alpha", service.SearchOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if want == "" {
					if len(got.Hits) != 0 || stats.Documents != 0 {
						t.Fatalf("want empty index, got %+v, %+v", got, stats)
					}
					return
				}
				tolerance := 0.0
				if tc.load == vector.Int8 {
					// The quantized row's inverse norm is rounded to float32.
					tolerance = 1e-7
				}
				if len(got.Hits) != 2 || got.Hits[0].BestChunk.DocID != want ||
					!(math.Abs(got.Hits[0].BestChunkDistance) <= tolerance) || got.Hits[1].BestChunkDistance != 1 {
					t.Fatalf("want %q first, got %+v", want, got.Hits)
				}
			}
			for _, doc := range []document.Document{testDocument("a", "alpha"), testDocument("b", "beta")} {
				if err := svc.AddDocument(ctx, doc); err != nil {
					t.Fatal(err)
				}
			}
			check("", true)
			if err := svc.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if tc.disk {
				svc, err = service.Open(ctx, client, service.OpenOptions{Path: cfg.Persistence.Path, Representation: tc.load})
				if err != nil {
					t.Fatal(err)
				}
			}
			check("a", false)
			for _, doc := range []document.Document{testDocument("a", "beta"), testDocument("b", "alpha")} {
				if err := svc.ReplaceDocument(ctx, doc); err != nil {
					t.Fatal(err)
				}
			}
			check("a", true)
			if err := svc.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := svc.Compact(ctx, index.CompactOptions{}); err != nil {
				t.Fatal(err)
			}
			check("b", false)
			for _, id := range []document.ID{"a", "b"} {
				if err := svc.DeleteDocument(ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			check("b", true)
			if err := svc.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			check("", false)
		})
	}
}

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
		{name: "empty root", ctx: t.Context(), client: client, want: os.ErrInvalid},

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
	var gen index.Generation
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
	loadedConfig, err := index.Inspect(ctx, root, index.Limits{})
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
	raw, err := index.Open(ctx, root, index.OpenOptions{})
	if err != nil || raw.Status().Generation != loaded.Statistics().Storage.Generation {
		t.Fatal(err)
	}
	if stats := raw.Index().Statistics(); stats.Segments != 1 || stats.PhysicalVectors != 1 {
		t.Fatalf("unexpected stored state: %+v", stats)
	}
	got, err := loaded.Search(ctx, "привет", service.SearchOptions{MaxResults: 1})
	if err != nil || len(got.Hits) != 1 {
		t.Fatalf("search after open: %+v, %v", got, err)
	}
	ref := got.Hits[0].BestChunk
	if ref.DocID != doc.ID || ref.Field != "заголовок" || ref.ID != "заголовок/chunk-000000" {
		t.Fatalf("loaded ref = %+v", ref)
	}
}

func TestServiceOpenRejectsChangedModelContract(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := persistentTestClient(t, "v1")
	opts := service.OpenOptions{Path: t.TempDir()}
	cfg := persistentTestConfig(t, client)
	cfg.Persistence = &service.PersistenceConfig{Path: opts.Path}
	svc, err := service.New(ctx, client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"alpha", "beta"} {
		if err := svc.AddDocument(ctx, testDocument(id, id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	generation := svc.Statistics().Storage.Generation

	for _, tc := range []struct {
		name   string
		change func(*embedding.Model)
	}{
		{"id", func(m *embedding.Model) { m.ID = "other" }},
		{"revision", func(m *embedding.Model) { m.Revision = "v2" }},
		{"dimensions", func(m *embedding.Model) { m.Dimensions++ }},
		{"unknown context is not a wildcard", func(m *embedding.Model) { m.ContextTokens = 512 }},
		{"document prefix", func(m *embedding.Model) { m.DocumentPrefix = "document: " }},
		{"query prefix", func(m *embedding.Model) { m.QueryPrefix = "query: " }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := client.Model()
			tc.change(&model)
			other, err := embedding.NewClient(model, func(context.Context, []string) ([][]float32, error) {
				t.Error("Open called Embed with an incompatible model")
				return nil, embedding.ErrInvalidResult
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := service.Open(t.Context(), other, opts)
			if got != nil || !errors.Is(err, service.ErrModelServiceUnavailable) ||
				!errors.Is(err, index.ErrImmutableConfigMismatch) {
				t.Fatalf("expected model mismatch and no service, got %v, %v", got, err)
			}
			restored, err := service.Open(t.Context(), client, opts)
			if err != nil {
				t.Fatal(err)
			}
			if stats := restored.Statistics(); stats.Storage.Generation != generation || stats.Documents != 2 || stats.Pending {
				t.Fatalf("rejected open changed committed state: %+v", stats)
			}
			assertSearchHit(t, restored, "alpha", "alpha")
			assertSearchHit(t, restored, "beta", "beta")
		})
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

	if _, err := service.Open(ctx, persistentTestClient(t, "v2"), service.OpenOptions{Path: root}); !errors.Is(err, service.ErrModelServiceUnavailable) ||
		!errors.Is(err, index.ErrImmutableConfigMismatch) || !strings.Contains(err.Error(), "revision") {
		t.Fatalf("Open() lost model revision mismatch: %v", err)
	}
	if _, err := service.Open(ctx, client, service.OpenOptions{Path: root}); !errors.Is(err, index.ErrCorrupt) {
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

	if _, err := service.Open(ctx, persistentTestClient(t, "v2"), service.OpenOptions{Path: root}); !errors.Is(err, index.ErrCorrupt) {
		t.Fatalf("Open() error = %v, want ErrCorrupt", err)
	}
}

func TestServiceOpenRejectsRawIndexGeneration(t *testing.T) {
	client := persistentTestClient(t, "v1")
	root := t.TempDir()
	if _, err := index.Create(t.Context(), root, persistentTestConfig(t, client).Index, index.CreateOptions{}); err != nil {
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
	limits := index.DefaultLimits()
	limits.MaxDimensions = 1
	_, err = service.Open(t.Context(), client, service.OpenOptions{Path: root, Limits: limits})
	if !errors.Is(err, index.ErrLimitExceeded) {
		t.Fatalf("Open() limit error = %v, want ErrLimitExceeded", err)
	}
}

func persistentTestClient(t *testing.T, revision string) embedding.Client {
	t.Helper()
	client, err := embedding.NewClient(embedding.Model{
		ID: "persistent-test", Revision: revision, Dimensions: 2,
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
	if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != want {
		t.Fatalf("Search(%q) hits = %+v, want %q", query, result.Hits, want)
	}
}

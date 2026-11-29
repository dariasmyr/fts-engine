package semanticpersist_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func testPipeline(t *testing.T, svc *service.Service) *service.PipelineConfig {
	t.Helper()
	config, ok := svc.Config()
	if !ok {
		t.Fatal("expected a model-backed service")
	}
	return &config.Pipeline
}

func TestServiceLoadRejectsInvalidArguments(t *testing.T) {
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
			if _, err := semanticpersist.Load(tt.ctx, tt.root, semanticpersist.LoadOptions{Client: tt.client}); !errors.Is(err, tt.want) {
				t.Fatalf("LoadService() error = %v, want %v", err, tt.want)
			}
		})
	}
}

type invalidPersistenceClient struct{}

func (invalidPersistenceClient) Model() embedding.Model { return embedding.Model{} }

func (invalidPersistenceClient) Embed(context.Context, []string) ([][]float32, error) {
	return nil, nil
}

func TestCommitAndExportServiceLoadRoundTrip(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, client)
	semanticService, err := service.New(client, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := semanticService.AddDocument(ctx, testDocument("alpha", "alpha")); err != nil {
		t.Fatal(err)
	}
	generation, err := semanticpersist.CommitAndExportTo(
		ctx,
		root,
		semanticService.Index(),
		semanticpersist.ExportOptions{
			Pipeline:           testPipeline(t, semanticService),
			ExpectedGeneration: &semanticpersist.Generation{},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if generation.ID != 1 {
		t.Fatalf("generation = %d, want 1", generation.ID)
	}
	assertSearchHit(t, semanticService, "alpha", "alpha")
	savedMetadata, _, err := semanticService.Index().CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}

	loadedResult, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: client})
	loaded, loadedGeneration := loadedResult.Service, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if loadedGeneration != generation {
		t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, generation.ID)
	}
	if loadedResult.Index == nil || loadedResult.Service == nil {
		t.Fatal("Load with a client must return both the index and the service")
	}
	raw, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if raw.Index == nil || raw.Service != nil || raw.Generation != loadedGeneration {
		t.Fatalf("Load without a client must return only the index and generation %d", loadedGeneration.ID)
	}
	loadedMetadata, _, err := loaded.Index().CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if loadedMetadata.ID != savedMetadata.ID {
		t.Fatalf("loaded index ID = %x, want %x", loadedMetadata.ID, savedMetadata.ID)
	}
	assertSearchHit(t, loaded, "alpha", "alpha")

	if err := loaded.AddDocument(ctx, testDocument("beta", "beta")); err != nil {
		t.Fatal(err)
	}
	next, err := semanticpersist.CommitAndExportTo(
		ctx,
		root,
		loaded.Index(),
		semanticpersist.ExportOptions{
			Pipeline:           testPipeline(t, loaded),
			ExpectedGeneration: &loadedGeneration,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if next.ID != 2 {
		t.Fatalf("next generation = %d, want 2", next.ID)
	}

	_, err = semanticpersist.ExportTo(
		ctx,
		root,
		exportedServiceIndex(t, ctx, semanticService),
		semanticpersist.ExportOptions{ExpectedGeneration: &semanticpersist.Generation{}},
	)
	if !errors.Is(err, semanticpersist.ErrStaleGeneration) {
		t.Fatalf("first ExportTo() over existing data error = %v, want ErrStaleGeneration", err)
	}
}

func TestServiceLoadRestoresSavedConfig(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, client)
	config.Pipeline.Chunking = chunk.Config{TargetBytes: 32, MaxBytes: 48, OverlapBytes: 4}
	semanticService, err := service.New(client, config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := semanticpersist.ExportTo(
		ctx,
		root,
		semanticService.Index(),
		semanticpersist.ExportOptions{Pipeline: testPipeline(t, semanticService), ExpectedGeneration: &semanticpersist.Generation{}},
	); err != nil {
		t.Fatal(err)
	}

	loadedResult, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: client})
	loaded := loadedResult.Service
	if err != nil {
		t.Fatalf("ServiceLoad(): %v", err)
	}
	if loaded == nil {
		t.Fatal("ServiceLoad() returned nil service")
	}
	loadedConfig, loadedOK := loaded.Config()
	if !loadedOK || loadedConfig != config {
		t.Fatalf("loaded config = %+v, want saved %+v", loadedConfig, config)
	}

	_, err = semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: persistentTestClient(t, "v2")})
	if !errors.Is(err, service.ErrModelServiceUnavailable) {
		t.Fatalf("ServiceLoad() mismatch error = %v, want service.ErrModelServiceUnavailable", err)
	}
}

func TestServiceLoadRoundTripsUnicodeMetadata(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	semanticService, err := service.New(client, persistentTestConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	document := fts.Document{
		ID: "документ",
		Fields: map[string]fts.FieldData{
			"заголовок": {Text: "привет"},
		},
	}
	if err := semanticService.AddDocument(ctx, document); err != nil {
		t.Fatal(err)
	}
	if _, err := semanticpersist.CommitAndExportTo(
		ctx,
		root,
		semanticService.Index(),
		semanticpersist.ExportOptions{Pipeline: testPipeline(t, semanticService), ExpectedGeneration: &semanticpersist.Generation{}},
	); err != nil {
		t.Fatal(err)
	}

	loadedResult, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: client})
	loaded := loadedResult.Service
	if err != nil {
		t.Fatal(err)
	}
	indexMetadata, _, err := loaded.Index().CommittedData(ctx)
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
	if ref.DocID != document.ID || ref.Field != "заголовок" || ref.ID != "заголовок/chunk-000000" {
		t.Fatalf("loaded ref = %+v", ref)
	}
}

func TestServiceLoadChecksModelBeforeSegmentObjects(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	semanticService, err := service.New(client, persistentTestConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	if err := semanticService.AddDocument(ctx, testDocument("alpha", "alpha")); err != nil {
		t.Fatal(err)
	}
	if _, err := semanticpersist.CommitAndExportTo(
		ctx,
		root,
		semanticService.Index(),
		semanticpersist.ExportOptions{Pipeline: testPipeline(t, semanticService), ExpectedGeneration: &semanticpersist.Generation{}},
	); err != nil {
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

	if _, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: persistentTestClient(t, "v2")}); !errors.Is(err, service.ErrModelServiceUnavailable) {
		t.Fatalf("ServiceLoad() mismatch error = %v, want service.ErrModelServiceUnavailable", err)
	}
	if _, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: client}); !errors.Is(err, semanticpersist.ErrCorrupt) {
		t.Fatalf("ServiceLoad() segment error = %v, want ErrCorrupt", err)
	}
}

func TestServiceLoadChecksMetadataBeforeModel(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	semanticService, err := service.New(client, persistentTestConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := semanticpersist.ExportTo(
		ctx,
		root,
		semanticService.Index(),
		semanticpersist.ExportOptions{Pipeline: testPipeline(t, semanticService), ExpectedGeneration: &semanticpersist.Generation{}},
	); err != nil {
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

	if _, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: persistentTestClient(t, "v2")}); !errors.Is(err, semanticpersist.ErrCorrupt) {
		t.Fatalf("ServiceLoad() error = %v, want ErrCorrupt", err)
	}
}

func TestServiceLoadRejectsRawIndexGeneration(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	client := persistentTestClient(t, "v1")
	semanticService, err := service.New(client, persistentTestConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := semanticpersist.ExportTo(
		ctx,
		root,
		exportedServiceIndex(t, ctx, semanticService),
		semanticpersist.ExportOptions{ExpectedGeneration: &semanticpersist.Generation{}},
	); err != nil {
		t.Fatal(err)
	}

	if _, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: client}); !errors.Is(err, service.ErrModelServiceUnavailable) {
		t.Fatalf("ServiceLoad() error = %v, want service.ErrModelServiceUnavailable", err)
	}
}

func TestServiceLoadPreservesCancellationAndPersistenceLimits(t *testing.T) {
	client := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, client)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := semanticpersist.Load(ctx, t.TempDir(), semanticpersist.LoadOptions{Client: client}); !errors.Is(err, context.Canceled) {
		t.Fatalf("ServiceLoad() error = %v, want context canceled", err)
	}

	root := t.TempDir()
	semanticService, err := service.New(client, config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := semanticpersist.ExportTo(
		t.Context(),
		root,
		semanticService.Index(),
		semanticpersist.ExportOptions{Pipeline: testPipeline(t, semanticService), ExpectedGeneration: &semanticpersist.Generation{}},
	); err != nil {
		t.Fatal(err)
	}
	limits := semanticpersist.DefaultLimits()
	limits.MaxDimensions = 1
	_, err = semanticpersist.Load(t.Context(), root, semanticpersist.LoadOptions{Client: client, Limits: limits})
	if !errors.Is(err, semanticpersist.ErrLimitExceeded) {
		t.Fatalf("ServiceLoad() limit error = %v, want ErrLimitExceeded", err)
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

func exportedServiceIndex(
	t *testing.T,
	ctx context.Context,
	semanticService *service.Service,
) *index.Index {
	t.Helper()
	indexMetadata, segmentIndexes, err := semanticService.Index().CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	index, err := index.Restore(ctx, indexMetadata, segmentIndexes)
	if err != nil {
		t.Fatal(err)
	}
	return index
}

func testDocument(id, text string) fts.Document {
	return fts.Document{
		ID: fts.DocID(id),
		Fields: map[string]fts.FieldData{
			fts.DefaultField: {Text: text},
		},
	}
}

func assertSearchHit(t *testing.T, semanticService *service.Service, query string, want fts.DocID) {
	t.Helper()
	result, err := semanticService.Search(t.Context(), query, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != want {
		t.Fatalf("Search(%q) hits = %+v, want %q", query, result.Hits, want)
	}
}

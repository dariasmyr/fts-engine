package persistence_test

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

func TestCompactAndSaveServiceRestoresModel(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	client := persistentTestClient(t, "v1")
	cfg := persistentTestConfig(t, client)
	cfg.Index.Representation = vector.Int8
	svc, err := service.New(client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	var gen semanticpersist.Generation
	for _, id := range []string{"alpha", "beta"} {
		if err := svc.AddDocument(ctx, testDocument(id, id)); err != nil {
			t.Fatal(err)
		}
		gen, err = semanticpersist.CommitAndSaveService(ctx, root, svc, semanticpersist.SaveOptions{ExpectedCurrentGeneration: &gen})
		if err != nil {
			t.Fatal(err)
		}
		// Resume the next batch from the checkpoint, just as the demo does.
		loaded, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: client, Representation: vector.Int8})
		if err != nil {
			t.Fatal(err)
		}
		svc = loaded.Service
	}
	opts := semanticpersist.CompactAndSaveOptions{SaveOptions: semanticpersist.SaveOptions{ExpectedCurrentGeneration: &gen}, Policy: &index.CompactionPolicy{MergeSegmentThreshold: 2}}
	next, err := semanticpersist.CompactAndSaveService(ctx, root, svc, opts)
	if err != nil || next.ID != gen.ID+1 {
		t.Fatalf("compact: %+v %v", next, err)
	}
	loaded, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: client})
	if err != nil || loaded.Service == nil || loaded.Service.Index() != nil || loaded.Service.Statistics().Segments != 1 || loaded.Generation != next {
		t.Fatalf("reload: %+v %v", loaded, err)
	}
	assertSearchHit(t, loaded.Service, "alpha", "alpha")
	skip, err := semanticpersist.CompactAndSaveService(ctx, root, svc, opts)
	if err != nil || skip.ID != 0 {
		t.Fatalf("policy no-op: %+v %v", skip, err)
	}
	opts.Pipeline = &service.PipelineConfig{}
	if _, err := semanticpersist.CompactAndSaveService(ctx, root, svc, opts); !errors.Is(err, semanticpersist.ErrImmutableConfigMismatch) {
		t.Fatal(err)
	}
}

func TestCommitAndSaveServiceLoadRoundTrip(t *testing.T) {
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
	generation, err := semanticpersist.CommitAndSaveService(
		ctx,
		root,
		semanticService,
		semanticpersist.SaveOptions{
			ExpectedCurrentGeneration: &semanticpersist.Generation{},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if generation.ID != 1 {
		t.Fatalf("generation = %d, want 1", generation.ID)
	}
	assertSearchHit(t, semanticService, "alpha", "alpha")
	savedMetadata, err := semanticService.Snapshot(ctx)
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
	if loadedResult.Index != nil || loadedResult.Service == nil || loadedResult.Service.Index() != nil {
		t.Fatal("Load with a client must return only an isolated service")
	}
	raw, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if raw.Index == nil || raw.Service != nil || raw.Generation != loadedGeneration {
		t.Fatalf("Load without a client must return only the index and generation %d", loadedGeneration.ID)
	}
	loadedMetadata, err := loaded.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if loadedMetadata.Revision.ID != savedMetadata.Revision.ID {
		t.Fatalf("loaded index ID = %x, want %x", loadedMetadata.Revision.ID, savedMetadata.Revision.ID)
	}
	assertSearchHit(t, loaded, "alpha", "alpha")

	if err := loaded.AddDocument(ctx, testDocument("beta", "beta")); err != nil {
		t.Fatal(err)
	}
	next, err := semanticpersist.CommitAndSaveService(
		ctx,
		root,
		loaded,
		semanticpersist.SaveOptions{
			ExpectedCurrentGeneration: &loadedGeneration,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if next.ID != 2 {
		t.Fatalf("next generation = %d, want 2", next.ID)
	}

	_, err = semanticpersist.Save(
		ctx,
		root,
		restoredServiceIndex(t, ctx, semanticService),
		semanticpersist.SaveOptions{ExpectedCurrentGeneration: &semanticpersist.Generation{}},
	)
	if !errors.Is(err, semanticpersist.ErrStaleGeneration) {
		t.Fatalf("first Save() over existing data error = %v, want ErrStaleGeneration", err)
	}
}

func TestModelBoundFirstSaveRejectsPipelineOverride(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	modelA := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, modelA)
	svc, err := service.New(modelA, config)
	if err != nil {
		t.Fatal(err)
	}
	if svc.Index() != nil {
		t.Fatal("model-backed service exposes a path for raw ingestion")
	}
	if err := svc.AddDocument(ctx, testDocument("alpha", "alpha")); err != nil {
		t.Fatal(err)
	}
	other := config.Pipeline
	other.Model.ID, other.Model.Revision = "different-model", "v2"
	other.Model.DocumentPrefix, other.Model.QueryPrefix = "B document: ", "B query: "
	first := semanticpersist.Generation{}
	for _, tc := range []struct {
		name string
		save func(context.Context, string, *service.Service, semanticpersist.SaveOptions) (semanticpersist.Generation, error)
	}{
		{"committed-save", semanticpersist.SaveService},
		{"commit-and-save", semanticpersist.CommitAndSaveService},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.save(ctx, root, svc, semanticpersist.SaveOptions{
				Pipeline: &other, ExpectedCurrentGeneration: &first,
			}); !errors.Is(err, semanticpersist.ErrImmutableConfigMismatch) {
				t.Fatalf("pipeline override error = %v, want ErrImmutableConfigMismatch", err)
			}
			if _, err := os.Stat(filepath.Join(root, "CURRENT")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rejected save touched CURRENT: %v", err)
			}
		})
	}
	if _, err := svc.Snapshot(ctx); !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("rejected save did not keep pending mutations: %v", err)
	}
	saved, err := semanticpersist.CommitAndSaveService(ctx, root, svc, semanticpersist.SaveOptions{ExpectedCurrentGeneration: &first})
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := semanticpersist.ReadCurrentMetadata(ctx, root, semanticpersist.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if metadata.Generation.ID != saved.ID || !metadata.HasPipeline || metadata.Pipeline != config.Pipeline {
		t.Fatalf("unexpected saved contract: %+v", metadata)
	}
	loaded, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: modelA})
	if err != nil {
		t.Fatal(err)
	}
	assertSearchHit(t, loaded.Service, "alpha", "alpha")
	if _, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: persistentTestClient(t, "v2")}); !errors.Is(err, service.ErrModelServiceUnavailable) {
		t.Fatalf("load with a different model revision = %v, want ErrModelServiceUnavailable", err)
	}

	// A deliberately detached raw index still supports a caller assertion.
	// Unlike the model-bound API, this does not attest vector provenance.
	rawRoot := t.TempDir()
	if _, err := semanticpersist.Save(ctx, rawRoot, restoredServiceIndex(t, ctx, svc), semanticpersist.SaveOptions{
		Pipeline: &other, ExpectedCurrentGeneration: &first,
	}); err != nil {
		t.Fatalf("explicit raw import assertion was rejected: %v", err)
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
	if _, err := semanticpersist.SaveService(
		ctx,
		root,
		semanticService,
		semanticpersist.SaveOptions{ExpectedCurrentGeneration: &semanticpersist.Generation{}},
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
	doc := document.Document{
		ID: "документ",
		Fields: map[string]document.FieldData{
			"заголовок": {Text: "привет"},
		},
	}
	if err := semanticService.AddDocument(ctx, doc); err != nil {
		t.Fatal(err)
	}
	if _, err := semanticpersist.CommitAndSaveService(
		ctx,
		root,
		semanticService,
		semanticpersist.SaveOptions{ExpectedCurrentGeneration: &semanticpersist.Generation{}},
	); err != nil {
		t.Fatal(err)
	}

	loadedResult, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Client: client})
	loaded := loadedResult.Service
	if err != nil {
		t.Fatal(err)
	}
	indexMetadata, err := loaded.Snapshot(ctx)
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
	if _, err := semanticpersist.CommitAndSaveService(
		ctx,
		root,
		semanticService,
		semanticpersist.SaveOptions{ExpectedCurrentGeneration: &semanticpersist.Generation{}},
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
	if _, err := semanticpersist.SaveService(
		ctx,
		root,
		semanticService,
		semanticpersist.SaveOptions{ExpectedCurrentGeneration: &semanticpersist.Generation{}},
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
	if _, err := semanticpersist.Save(
		ctx,
		root,
		restoredServiceIndex(t, ctx, semanticService),
		semanticpersist.SaveOptions{ExpectedCurrentGeneration: &semanticpersist.Generation{}},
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
	if _, err := semanticpersist.SaveService(
		t.Context(),
		root,
		semanticService,
		semanticpersist.SaveOptions{ExpectedCurrentGeneration: &semanticpersist.Generation{}},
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

func restoredServiceIndex(
	t *testing.T,
	ctx context.Context,
	semanticService *service.Service,
) *index.Index {
	t.Helper()
	indexMetadata, err := semanticService.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	index, err := index.Restore(ctx, indexMetadata)
	if err != nil {
		t.Fatal(err)
	}
	return index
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
	result, err := semanticService.Search(t.Context(), query, 1, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != want {
		t.Fatalf("Search(%q) hits = %+v, want %q", query, result.Hits, want)
	}
}

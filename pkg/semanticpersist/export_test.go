package semanticpersist

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestExportRejectsPendingMutations(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "store")
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "pending", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	_, err := ExportTo(ctx, root, idx, ExportOptions{
		ExpectedGeneration: &Generation{},
	})
	if !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("ExportTo() error = %v, want index.ErrPendingMutations", err)
	}
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("storage root error = %v, want os.ErrNotExist", err)
	}
}

func TestExportEntryPointsValidatePublicBoundary(t *testing.T) {
	idx := newTestIndex(t)
	var nilIndex *index.Index

	entryPoints := []struct {
		name      string
		nilCall   func(context.Context, ExportOptions) (Generation, error)
		validCall func(context.Context, ExportOptions) (Generation, error)
	}{
		{
			name: "ExportTo",
			nilCall: func(ctx context.Context, options ExportOptions) (Generation, error) {
				return ExportTo(ctx, t.TempDir(), nilIndex, options)
			},
			validCall: func(ctx context.Context, options ExportOptions) (Generation, error) {
				return ExportTo(ctx, t.TempDir(), idx, options)
			},
		},
		{
			name: "CommitAndExportTo",
			nilCall: func(ctx context.Context, options ExportOptions) (Generation, error) {
				return CommitAndExportTo(ctx, t.TempDir(), nilIndex, options)
			},
			validCall: func(ctx context.Context, options ExportOptions) (Generation, error) {
				return CommitAndExportTo(ctx, t.TempDir(), idx, options)
			},
		},
	}
	for _, entryPoint := range entryPoints {
		t.Run(entryPoint.name, func(t *testing.T) {
			if _, err := entryPoint.nilCall(t.Context(), ExportOptions{}); !errors.Is(err, ErrExpectedGenerationRequired) {
				t.Fatalf("missing expected generation error = %v, want ErrExpectedGenerationRequired", err)
			}
			options := ExportOptions{ExpectedGeneration: &Generation{}}
			if _, err := entryPoint.nilCall(t.Context(), options); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("typed nil receiver error = %v, want ErrCorrupt", err)
			}
			invalidOptions := options
			invalidOptions.Limits.MaxFileBytes = math.MaxUint64
			if _, err := entryPoint.validCall(t.Context(), invalidOptions); !errors.Is(err, ErrLimitExceeded) {
				t.Fatalf("invalid limits error = %v, want ErrLimitExceeded", err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := entryPoint.validCall(ctx, options); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled context error = %v, want context.Canceled", err)
			}
		})
	}
}

type commitAndExportFixture struct {
	commit   func(context.Context, func(index.IndexMetadata, []*hnsw.Index) error) error
	export   func(context.Context) (index.IndexMetadata, []*hnsw.Index, error)
	stage    func(context.Context, string) error
	contains func(context.Context, string) (bool, error)
	load     func(context.Context, string) (index.IndexMetadata, Generation, error)
	exportTo func(context.Context, string, Generation) (Generation, error)
	pipeline *service.PipelineConfig
}

func commitAndExportFixtures() []struct {
	name string
	new  func(*testing.T) commitAndExportFixture
} {
	return []struct {
		name string
		new  func(*testing.T) commitAndExportFixture
	}{
		{name: "raw index", new: newRawCommitAndExportFixture},
		{name: "model service", new: newServiceCommitAndExportFixture},
	}
}

func newRawCommitAndExportFixture(t *testing.T) commitAndExportFixture {
	t.Helper()
	idx := newTestIndex(t)
	return commitAndExportFixture{
		commit: idx.CommitWithExport,
		export: idx.CommittedData,
		stage: func(ctx context.Context, documentID string) error {
			vector := []float32{1, 2}
			if documentID == "candidate" {
				vector = []float32{3, 4}
			}
			return stageTestDocument(ctx, idx, fts.DocID(documentID), vector)
		},
		contains: func(ctx context.Context, documentID string) (bool, error) {
			query := []float32{1, 2}
			if documentID == "candidate" {
				query = []float32{3, 4}
			}
			result, err := idx.Search(
				ctx,
				[][]float32{query},
				2,
				index.QueryConfig{},
			)
			if err != nil {
				return false, err
			}
			for _, hit := range result.Hits {
				if hit.DocID == fts.DocID(documentID) {
					return true, nil
				}
			}
			return false, nil
		},
		load: func(ctx context.Context, root string) (index.IndexMetadata, Generation, error) {
			loadedResult, err := Load(ctx, root, LoadOptions{})
			loaded, generation := loadedResult.Index, loadedResult.Generation
			if err != nil {
				return index.IndexMetadata{}, Generation{}, err
			}
			indexMetadata, _, err := loaded.CommittedData(ctx)
			return indexMetadata, generation, err
		},
		exportTo: func(ctx context.Context, root string, expected Generation) (Generation, error) {
			return CommitAndExportTo(ctx, root, idx, ExportOptions{ExpectedGeneration: &expected})
		},
	}
}

func newServiceCommitAndExportFixture(t *testing.T) commitAndExportFixture {
	t.Helper()
	client := newLineageTestClient(t)
	config, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	semanticService, err := service.New(client, config)
	if err != nil {
		t.Fatal(err)
	}
	pipeline := config.Pipeline
	return commitAndExportFixture{
		commit: semanticService.Index().CommitWithExport,
		export: semanticService.Index().CommittedData,
		stage: func(ctx context.Context, documentID string) error {
			return semanticService.AddDocument(ctx, persistenceDocument(documentID))
		},
		contains: func(ctx context.Context, documentID string) (bool, error) {
			result, err := semanticService.Search(ctx, documentID, 2)
			if err != nil {
				return false, err
			}
			for _, hit := range result.Hits {
				if hit.DocID == fts.DocID(documentID) {
					return true, nil
				}
			}
			return false, nil
		},
		load: func(ctx context.Context, root string) (index.IndexMetadata, Generation, error) {
			loadedResult, err := Load(ctx, root, LoadOptions{Client: client})
			loaded, generation := loadedResult.Service, loadedResult.Generation
			if err != nil {
				return index.IndexMetadata{}, Generation{}, err
			}
			indexMetadata, _, err := loaded.Index().CommittedData(ctx)
			return indexMetadata, generation, err
		},
		exportTo: func(ctx context.Context, root string, expected Generation) (Generation, error) {
			return CommitAndExportTo(ctx, root, semanticService.Index(), ExportOptions{Pipeline: &pipeline, ExpectedGeneration: &expected})
		},
		pipeline: &pipeline,
	}
}

func TestCommitAndExportFailureBeforeCurrentKeepsMutationPending(t *testing.T) {
	for _, tt := range commitAndExportFixtures() {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			fixture := tt.new(t)
			if err := fixture.stage(ctx, "baseline"); err != nil {
				t.Fatal(err)
			}
			previous, err := fixture.exportTo(ctx, root, Generation{})
			if err != nil {
				t.Fatal(err)
			}
			if err := fixture.stage(ctx, "candidate"); err != nil {
				t.Fatal(err)
			}

			failed := errors.New("injected save failure")
			cfg, err := storage.NewSettings(storage.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.Checkpoints = testCheckpoints(exportFaultInjector{beforeStep: func(checkpoint storage.Checkpoint) error {
				if checkpoint == storage.CheckpointWriteCurrent {
					return failed
				}
				return nil
			}})
			if _, err := commitAndExport(ctx, root, fixture.commit, fixture.pipeline, previous.ID, cfg); !errors.Is(err, failed) {
				t.Fatalf("commitAndExport() error = %v, want injected failure", err)
			}
			if _, _, err := fixture.export(ctx); !errors.Is(err, index.ErrPendingMutations) {
				t.Fatalf("Export() error = %v, want ErrPendingMutations", err)
			}
			visible, err := fixture.contains(ctx, "candidate")
			if err != nil {
				t.Fatal(err)
			}
			if visible {
				t.Fatal("failed candidate became searchable")
			}
			loadedMetadata, loadedGeneration, err := fixture.load(ctx, root)
			if err != nil {
				t.Fatal(err)
			}
			if loadedGeneration != previous || loadedMetadata.IndexVersion != 1 {
				t.Fatalf("loaded generation/revision = %d/%d, want %d/1", loadedGeneration.ID, loadedMetadata.IndexVersion, previous.ID)
			}
			if _, err := fixture.exportTo(ctx, root, previous); err != nil {
				t.Fatalf("public retry failed: %v", err)
			}
			committed, _, err := fixture.export(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if committed.IndexVersion != 2 {
				t.Fatalf("revision after retry = %d, want 2", committed.IndexVersion)
			}
		})
	}
}

func TestCommitAndExportIndeterminatePublishesCandidate(t *testing.T) {
	for _, tt := range commitAndExportFixtures() {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			fixture := tt.new(t)
			if err := fixture.stage(ctx, "candidate"); err != nil {
				t.Fatal(err)
			}

			cfg, err := storage.NewSettings(storage.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.Checkpoints = testCheckpoints(exportFaultInjector{afterStep: func(checkpoint storage.Checkpoint) error {
				if checkpoint == storage.CheckpointReplaceCurrent {
					return errors.New("after CURRENT replacement")
				}
				return nil
			}})
			generationID, err := commitAndExport(ctx, root, fixture.commit, fixture.pipeline, 0, cfg)
			if !errors.Is(err, ErrIndeterminate) {
				t.Fatalf("commitAndExport() error = %v, want ErrIndeterminate", err)
			}
			if generationID != 0 {
				t.Fatalf("generation ID = %d, want 0 for indeterminate result", generationID)
			}
			committed, _, err := fixture.export(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if committed.IndexVersion != 1 {
				t.Fatalf("in-memory revision = %d, want 1", committed.IndexVersion)
			}
			visible, err := fixture.contains(ctx, "candidate")
			if err != nil {
				t.Fatal(err)
			}
			if !visible {
				t.Fatal("indeterminate candidate was not published in memory")
			}
			loadedMetadata, loadedGeneration, err := fixture.load(ctx, root)
			if err != nil {
				t.Fatal(err)
			}
			if loadedGeneration.ID != 1 || loadedMetadata.IndexVersion != committed.IndexVersion {
				t.Fatalf("loaded generation/revision = %d/%d, want 1/%d", loadedGeneration.ID, loadedMetadata.IndexVersion, committed.IndexVersion)
			}
		})
	}
}

func testPipeline(tb testing.TB, svc *service.Service) *service.PipelineConfig {
	tb.Helper()
	config, ok := svc.Config()
	if !ok {
		tb.Fatal("expected a model-backed service")
	}
	return &config.Pipeline
}

func TestCommitAndExportPersistsPendingRevision(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "committed", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	generation, err := CommitAndExportTo(ctx, root, idx, ExportOptions{
		ExpectedGeneration: &Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if generation.ID != 1 {
		t.Fatalf("generation = %d, want 1", generation.ID)
	}

	loadedResult, err := Load(ctx, root, LoadOptions{})
	loaded, loadedGeneration := loadedResult.Index, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if loadedGeneration != generation {
		t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, generation.ID)
	}
	indexMetadata, _, err := loaded.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if indexMetadata.IndexVersion != 1 || len(indexMetadata.Segments) != 1 {
		t.Fatalf("loaded state = revision %d, segments %d; want 1, 1",
			indexMetadata.IndexVersion, len(indexMetadata.Segments))
	}
	if len(indexMetadata.Segments[0].Rows) != 1 {
		t.Fatalf("loaded rows = %d, want 1", len(indexMetadata.Segments[0].Rows))
	}
	if got := indexMetadata.Segments[0].Rows[0].Chunk.DocID; got != "committed" {
		t.Fatalf("loaded document = %q, want committed", got)
	}
}

func TestCommitAndExportStaleGenerationKeepsMutationPending(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "persisted", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	persistedGeneration, err := CommitAndExportTo(ctx, root, idx, ExportOptions{
		ExpectedGeneration: &Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := stageTestDocument(ctx, idx, "memory-only", []float32{3, 4}); err != nil {
		t.Fatal(err)
	}
	_, err = CommitAndExportTo(ctx, root, idx, ExportOptions{
		ExpectedGeneration: &Generation{},
	})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("CommitAndExportTo() error = %v, want ErrStaleGeneration", err)
	}

	if _, _, err := idx.CommittedData(ctx); !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("Export() error = %v, want index.ErrPendingMutations", err)
	}
	result, err := idx.Search(
		ctx,
		[][]float32{{3, 4}},
		2,
		index.QueryConfig{},
	)
	if err != nil {
		t.Fatal(err)
	}
	for _, hit := range result.Hits {
		if hit.DocID == "memory-only" {
			t.Fatalf("Search() exposed rejected candidate: %+v", result.Hits)
		}
	}

	loadedResult, err := Load(ctx, root, LoadOptions{})
	loaded, loadedGeneration := loadedResult.Index, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if loadedGeneration != persistedGeneration {
		t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, persistedGeneration.ID)
	}
	persistedMetadata, _, err := loaded.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if persistedMetadata.IndexVersion != 1 || len(persistedMetadata.Segments) != 1 {
		t.Fatalf("persisted state = revision %d, segments %d; want 1, 1",
			persistedMetadata.IndexVersion, len(persistedMetadata.Segments))
	}

	if err := stageTestDocument(ctx, idx, "next", []float32{5, 6}); err != nil {
		t.Fatal(err)
	}
	nextGeneration, err := CommitAndExportTo(ctx, root, idx, ExportOptions{
		ExpectedGeneration: &persistedGeneration,
	})
	if err != nil {
		t.Fatal(err)
	}
	if nextGeneration.ID != persistedGeneration.ID+1 {
		t.Fatalf("retry generation = %d, want %d",
			nextGeneration.ID, persistedGeneration.ID+1)
	}
	retriedMetadata, _, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if retriedMetadata.IndexVersion != 3 || len(retriedMetadata.Segments) != 2 {
		t.Fatalf("retried state = revision %d, segments %d; want 3, 2",
			retriedMetadata.IndexVersion, len(retriedMetadata.Segments))
	}
	if len(retriedMetadata.Segments[1].Rows) != 2 {
		t.Fatalf("retried pending rows = %d, want 2", len(retriedMetadata.Segments[1].Rows))
	}
}

func TestExportSameCommittedRevisionReusesSegmentObject(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "doc", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	first, err := CommitAndExportTo(ctx, root, idx, ExportOptions{
		ExpectedGeneration: &Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}
	objectsBefore, err := os.ReadDir(storage.NewLayout(root).Segments)
	if err != nil {
		t.Fatal(err)
	}

	second, err := ExportTo(ctx, root, idx, ExportOptions{ExpectedGeneration: &first})
	if err != nil {
		t.Fatal(err)
	}
	if second.ID != first.ID+1 {
		t.Fatalf("second generation = %d, want %d", second.ID, first.ID+1)
	}
	objectsAfter, err := os.ReadDir(storage.NewLayout(root).Segments)
	if err != nil {
		t.Fatal(err)
	}
	if len(objectsAfter) != len(objectsBefore) {
		t.Fatalf("segment objects after repeat save = %d, want %d", len(objectsAfter), len(objectsBefore))
	}

	loadedResult, err := Load(ctx, root, LoadOptions{})
	loaded := loadedResult.Index
	if err != nil {
		t.Fatal(err)
	}
	indexMetadata, _, err := loaded.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if indexMetadata.IndexVersion != 1 {
		t.Fatalf("loaded revision = %d, want 1", indexMetadata.IndexVersion)
	}
}

func TestCommitAndExportBlocksMutationUntilPersistenceCompletes(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "captured", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	writeStarted := make(chan struct{})
	releaseWrite := make(chan struct{})
	var startOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseWrite) }) }
	defer release()

	cfg, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Checkpoints = testCheckpoints(exportFaultInjector{
		beforeStep: func(checkpoint storage.Checkpoint) error {
			if checkpoint == storage.CheckpointWriteVectors {
				startOnce.Do(func() { close(writeStarted) })
				<-releaseWrite
			}
			return nil
		},
	})

	exportDone := make(chan error, 1)
	go func() {
		_, err := commitAndExport(ctx, root, idx.CommitWithExport, nil, 0, cfg)
		exportDone <- err
	}()
	<-writeStarted

	mutationDone := make(chan error, 1)
	go func() {
		mutationDone <- stageTestDocument(ctx, idx, "next", []float32{3, 4})
	}()
	select {
	case err := <-mutationDone:
		release()
		<-exportDone
		t.Fatalf("mutation completed before filesystem save: %v", err)
	case <-time.After(100 * time.Millisecond):
		// Expected: Prepare, ExportTo, and Publish share one mutation gate.
	}
	result, err := idx.Search(
		ctx,
		[][]float32{{1, 2}},
		1,
		index.QueryConfig{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 0 {
		t.Fatalf("Search() during save returned hits %+v, want previous empty view", result.Hits)
	}

	release()
	if err := <-exportDone; err != nil {
		t.Fatal(err)
	}
	if err := <-mutationDone; err != nil {
		t.Fatal(err)
	}
	result, err = idx.Search(
		ctx,
		[][]float32{{1, 2}},
		1,
		index.QueryConfig{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "captured" {
		t.Fatalf("Search() after save returned hits %+v, want captured", result.Hits)
	}
	if _, _, err := idx.CommittedData(ctx); !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("Export() error = %v, want pending mutation", err)
	}

	loadedResult, err := Load(ctx, root, LoadOptions{})
	loaded := loadedResult.Index
	if err != nil {
		t.Fatal(err)
	}
	indexMetadata, _, err := loaded.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(indexMetadata.Segments) != 1 {
		t.Fatalf("saved segments = %d, want 1", len(indexMetadata.Segments))
	}
	if len(indexMetadata.Segments[0].Rows) != 1 {
		t.Fatalf("saved rows = %d, want 1", len(indexMetadata.Segments[0].Rows))
	}
	if got := indexMetadata.Segments[0].Rows[0].Chunk.DocID; got != "captured" {
		t.Fatalf("saved document = %q, want captured", got)
	}
}

func TestExportFailureAfterExplicitCommitKeepsPreviousCurrent(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	client, err := embedding.NewClient(embedding.Model{
		ID: "failure-test", Revision: "v1", Dimensions: 2, ContextTokens: 512,
	}, func(_ context.Context, texts []string) ([][]float32, error) {
		vectors := make([][]float32, len(texts))
		for i, text := range texts {
			if strings.Contains(text, "beta") {
				vectors[i] = []float32{0, 1}
			} else {
				vectors[i] = []float32{1, 0}
			}
		}
		return vectors, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	config, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	semanticService, err := service.New(client, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := semanticService.AddDocument(ctx, persistenceDocument("alpha")); err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = ExportTo(ctx, root, semanticService.Index(), ExportOptions{
		Pipeline:           testPipeline(t, semanticService),
		ExpectedGeneration: &Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := semanticService.AddDocument(ctx, persistenceDocument("beta")); err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	_, err = ExportTo(ctx, root, semanticService.Index(), ExportOptions{
		Pipeline:           testPipeline(t, semanticService),
		ExpectedGeneration: &Generation{},
	})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("ExportTo() error = %v, want ErrStaleGeneration", err)
	}
	result, err := semanticService.Search(ctx, "beta", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "beta" {
		t.Fatalf("in-process Search() hits = %+v, want beta", result.Hits)
	}
	loadedResult, err := Load(ctx, root, LoadOptions{Client: client})
	loaded := loadedResult.Service
	if err != nil {
		t.Fatal(err)
	}
	result, err = loaded.Search(ctx, "beta", 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, hit := range result.Hits {
		if hit.DocID == "beta" {
			t.Fatalf("loaded Search() includes unsaved document: %+v", result.Hits)
		}
	}
}

func persistenceDocument(id string) fts.Document {
	return fts.Document{
		ID: fts.DocID(id),
		Fields: map[string]fts.FieldData{
			fts.DefaultField: {Text: id},
		},
	}
}

func stageTestDocument(
	ctx context.Context,
	idx *index.Index,
	docID fts.DocID,
	embedding []float32,
) error {
	return idx.AddDocument(ctx, docID, []index.ChunkEmbedding{{
		Ref: index.Ref{
			ID:      index.ChunkID(docID + "-chunk"),
			DocID:   docID,
			Field:   fts.DefaultField,
			EndByte: 1,
		},
		Embedding: embedding,
	}})
}

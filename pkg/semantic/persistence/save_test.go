package persistence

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

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func testSnapshot(t *testing.T, ctx context.Context, idx *index.Index) index.Snapshot {
	t.Helper()
	snapshot, err := idx.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func commitWithCheckpoints(ctx context.Context, root string, idx *index.Index, expected Generation, cfg settings) (Generation, error) {
	change, err := idx.PrepareCommit(ctx)
	if err != nil {
		return Generation{}, err
	}
	defer change.Close()
	return saveAndPublish(ctx, root, change, nil, expected, cfg)
}

func TestSaveRejectsPendingMutations(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "store")
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "pending", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	_, err := Save(ctx, root, idx, SaveOptions{
		ExpectedCurrentGeneration: &Generation{},
	})
	if !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("Save() error = %v, want index.ErrPendingMutations", err)
	}
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("storage root error = %v, want os.ErrNotExist", err)
	}
}

func TestSaveEntryPointsValidatePublicBoundary(t *testing.T) {
	idx := newTestIndex(t)
	var nilIndex *index.Index
	client := newLineageTestClient(t)
	config, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.New(client, config)
	if err != nil {
		t.Fatal(err)
	}

	entryPoints := []struct {
		name      string
		nilCall   func(context.Context, SaveOptions) (Generation, error)
		validCall func(context.Context, SaveOptions) (Generation, error)
	}{
		{
			name: "Save",
			nilCall: func(ctx context.Context, options SaveOptions) (Generation, error) {
				return Save(ctx, t.TempDir(), nilIndex, options)
			},
			validCall: func(ctx context.Context, options SaveOptions) (Generation, error) {
				return Save(ctx, t.TempDir(), idx, options)
			},
		},
		{
			name: "CommitAndSave",
			nilCall: func(ctx context.Context, options SaveOptions) (Generation, error) {
				return CommitAndSave(ctx, t.TempDir(), nilIndex, options)
			},
			validCall: func(ctx context.Context, options SaveOptions) (Generation, error) {
				return CommitAndSave(ctx, t.TempDir(), idx, options)
			},
		},
		{
			name: "SaveService",
			nilCall: func(ctx context.Context, options SaveOptions) (Generation, error) {
				return SaveService(ctx, t.TempDir(), nil, options)
			},
			validCall: func(ctx context.Context, options SaveOptions) (Generation, error) {
				return SaveService(ctx, t.TempDir(), svc, options)
			},
		},
		{
			name: "CommitAndSaveService",
			nilCall: func(ctx context.Context, options SaveOptions) (Generation, error) {
				return CommitAndSaveService(ctx, t.TempDir(), nil, options)
			},
			validCall: func(ctx context.Context, options SaveOptions) (Generation, error) {
				return CommitAndSaveService(ctx, t.TempDir(), svc, options)
			},
		},
	}
	for _, entryPoint := range entryPoints {
		t.Run(entryPoint.name, func(t *testing.T) {
			if _, err := entryPoint.nilCall(t.Context(), SaveOptions{}); !errors.Is(err, ErrExpectedGenerationRequired) {
				t.Fatalf("missing expected generation error = %v, want ErrExpectedGenerationRequired", err)
			}
			options := SaveOptions{ExpectedCurrentGeneration: &Generation{}}
			if _, err := entryPoint.nilCall(t.Context(), options); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("typed nil receiver error = %v, want ErrCorrupt", err)
			}
			invalidOptions := options
			invalidOptions.Limits.MaxFileBytes = math.MaxUint64
			if _, err := entryPoint.nilCall(t.Context(), invalidOptions); !errors.Is(err, ErrLimitExceeded) {
				t.Fatalf("nil source with invalid limits error = %v, want ErrLimitExceeded", err)
			}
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

func TestCommitAndSaveFailureBeforeCurrentKeepsMutationPending(t *testing.T) {
	t.Parallel()

	ctx, root := t.Context(), t.TempDir()
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "baseline", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	previous, err := CommitAndSave(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := stageTestDocument(ctx, idx, "candidate", []float32{3, 4}); err != nil {
		t.Fatal(err)
	}

	failed := errors.New("injected save failure")
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.checkpoints = checkpoints{beforeStep: func(checkpoint checkpoint) error {
		if checkpoint == checkpointWriteCurrent {
			return failed
		}
		return nil
	}}
	if _, err := commitWithCheckpoints(ctx, root, idx, previous, cfg); !errors.Is(err, failed) {
		t.Fatalf("commitWithCheckpoints() error = %v, want injected failure", err)
	}
	if _, err := idx.Snapshot(ctx); !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("Snapshot() error = %v, want ErrPendingMutations", err)
	}
	result, err := idx.Search(ctx, [][]float32{{3, 4}}, 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "baseline" {
		t.Fatalf("Search() after failure hits = %+v, want only baseline", result.Hits)
	}
	loaded, err := Load(ctx, root, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := loaded.Index.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Generation != previous || metadata.Revision.IndexVersion != 1 {
		t.Fatalf("loaded generation/revision = %d/%d, want %d/1", loaded.Generation.ID, metadata.Revision.IndexVersion, previous.ID)
	}
	if _, err := CommitAndSave(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &previous}); err != nil {
		t.Fatalf("public retry failed: %v", err)
	}
	committed, err := idx.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if committed.Revision.IndexVersion != 2 {
		t.Fatalf("revision after retry = %d, want 2", committed.Revision.IndexVersion)
	}
}

func TestCommitAndSaveIndeterminatePublishesCandidate(t *testing.T) {
	t.Parallel()

	ctx, root := t.Context(), t.TempDir()
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "candidate", []float32{3, 4}); err != nil {
		t.Fatal(err)
	}

	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.checkpoints = checkpoints{afterStep: func(checkpoint checkpoint) error {
		if checkpoint == checkpointReplaceCurrent {
			return errors.New("after CURRENT replacement")
		}
		return nil
	}}
	generation, err := commitWithCheckpoints(ctx, root, idx, Generation{}, cfg)
	if !errors.Is(err, ErrIndeterminate) || generation != (Generation{}) {
		t.Fatalf("commitWithCheckpoints() = (%+v, %v), want zero generation and ErrIndeterminate", generation, err)
	}
	loaded, err := Load(ctx, root, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Generation.ID != 1 {
		t.Fatalf("loaded generation = %d, want 1", loaded.Generation.ID)
	}
	for _, view := range []struct {
		name string
		idx  *index.Index
	}{
		{name: "in-memory", idx: idx},
		{name: "loaded", idx: loaded.Index},
	} {
		metadata, err := view.idx.Snapshot(ctx)
		if err != nil {
			t.Fatalf("%s Snapshot(): %v", view.name, err)
		}
		if metadata.Revision.IndexVersion != 1 {
			t.Fatalf("%s revision = %d, want 1", view.name, metadata.Revision.IndexVersion)
		}
		result, err := view.idx.Search(ctx, [][]float32{{3, 4}}, 1, index.QueryConfig{})
		if err != nil {
			t.Fatalf("%s Search(): %v", view.name, err)
		}
		if len(result.Hits) != 1 || result.Hits[0].DocID != "candidate" {
			t.Fatalf("%s Search() hits = %+v, want candidate", view.name, result.Hits)
		}
	}
}

func TestCommitAndSavePersistsPendingRevision(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "committed", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	generation, err := CommitAndSave(ctx, root, idx, SaveOptions{
		ExpectedCurrentGeneration: &Generation{},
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
	if loadedGeneration.ID != generation.ID {
		t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, generation.ID)
	}
	indexMetadata, err := loaded.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if indexMetadata.Revision.IndexVersion != 1 || len(indexMetadata.Segments) != 1 {
		t.Fatalf("loaded state = revision %d, segments %d; want 1, 1",
			indexMetadata.Revision.IndexVersion, len(indexMetadata.Segments))
	}
	if len(indexMetadata.Segments[0].Rows) != 1 {
		t.Fatalf("loaded rows = %d, want 1", len(indexMetadata.Segments[0].Rows))
	}
	if got := indexMetadata.Segments[0].Rows[0].Chunk.DocID; got != "committed" {
		t.Fatalf("loaded document = %q, want committed", got)
	}
}

func TestCommitAndSaveStaleGenerationKeepsMutationPending(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "persisted", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	persistedGeneration, err := CommitAndSave(ctx, root, idx, SaveOptions{
		ExpectedCurrentGeneration: &Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := stageTestDocument(ctx, idx, "memory-only", []float32{3, 4}); err != nil {
		t.Fatal(err)
	}
	_, err = CommitAndSave(ctx, root, idx, SaveOptions{
		ExpectedCurrentGeneration: &Generation{},
	})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("CommitAndSave() error = %v, want ErrStaleGeneration", err)
	}

	if _, err := idx.Snapshot(ctx); !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("Save() error = %v, want index.ErrPendingMutations", err)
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
	if loadedGeneration.ID != persistedGeneration.ID {
		t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, persistedGeneration.ID)
	}
	persistedMetadata, err := loaded.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if persistedMetadata.Revision.IndexVersion != 1 || len(persistedMetadata.Segments) != 1 {
		t.Fatalf("persisted state = revision %d, segments %d; want 1, 1",
			persistedMetadata.Revision.IndexVersion, len(persistedMetadata.Segments))
	}

	if err := stageTestDocument(ctx, idx, "next", []float32{5, 6}); err != nil {
		t.Fatal(err)
	}
	nextGeneration, err := CommitAndSave(ctx, root, idx, SaveOptions{
		ExpectedCurrentGeneration: &persistedGeneration,
	})
	if err != nil {
		t.Fatal(err)
	}
	if nextGeneration.ID != persistedGeneration.ID+1 {
		t.Fatalf("retry generation = %d, want %d",
			nextGeneration.ID, persistedGeneration.ID+1)
	}
	retriedMetadata, err := idx.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if retriedMetadata.Revision.IndexVersion != 3 || len(retriedMetadata.Segments) != 2 {
		t.Fatalf("retried state = revision %d, segments %d; want 3, 2",
			retriedMetadata.Revision.IndexVersion, len(retriedMetadata.Segments))
	}
	if len(retriedMetadata.Segments[1].Rows) != 2 {
		t.Fatalf("retried pending rows = %d, want 2", len(retriedMetadata.Segments[1].Rows))
	}
}

func TestSaveSameCommittedRevisionReusesSegmentObject(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	if err := stageTestDocument(ctx, idx, "doc", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	first, err := CommitAndSave(ctx, root, idx, SaveOptions{
		ExpectedCurrentGeneration: &Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}
	objectsBefore, err := os.ReadDir(newLayout(root).segments)
	if err != nil {
		t.Fatal(err)
	}

	second, err := Save(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &first})
	if err != nil {
		t.Fatal(err)
	}
	if second.ID != first.ID+1 {
		t.Fatalf("second generation = %d, want %d", second.ID, first.ID+1)
	}
	objectsAfter, err := os.ReadDir(newLayout(root).segments)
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
	indexMetadata, err := loaded.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if indexMetadata.Revision.IndexVersion != 1 {
		t.Fatalf("loaded revision = %d, want 1", indexMetadata.Revision.IndexVersion)
	}
}

func TestCommitAndSaveBlocksMutationUntilPersistenceCompletes(t *testing.T) {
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

	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.checkpoints = checkpoints{
		beforeStep: func(checkpoint checkpoint) error {
			if checkpoint == checkpointWriteVectors {
				startOnce.Do(func() { close(writeStarted) })
				<-releaseWrite
			}
			return nil
		},
	}

	saveDone := make(chan error, 1)
	go func() {
		_, err := commitWithCheckpoints(ctx, root, idx, Generation{}, cfg)
		saveDone <- err
	}()
	<-writeStarted

	mutationDone := make(chan error, 1)
	go func() {
		mutationDone <- stageTestDocument(ctx, idx, "next", []float32{3, 4})
	}()
	select {
	case err := <-mutationDone:
		release()
		<-saveDone
		t.Fatalf("mutation completed before filesystem save: %v", err)
	case <-time.After(100 * time.Millisecond):
		// Expected: Prepare, Save, and Publish share one mutation gate.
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
	if err := <-saveDone; err != nil {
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
	if _, err := idx.Snapshot(ctx); !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("Save() error = %v, want pending mutation", err)
	}

	loadedResult, err := Load(ctx, root, LoadOptions{})
	loaded := loadedResult.Index
	if err != nil {
		t.Fatal(err)
	}
	indexMetadata, err := loaded.Snapshot(ctx)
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

func TestSaveFailureAfterExplicitCommitKeepsPreviousCurrent(t *testing.T) {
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
	_, err = SaveService(ctx, root, semanticService, SaveOptions{
		ExpectedCurrentGeneration: &Generation{},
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

	_, err = SaveService(ctx, root, semanticService, SaveOptions{
		ExpectedCurrentGeneration: &Generation{},
	})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Save() error = %v, want ErrStaleGeneration", err)
	}
	result, err := semanticService.Search(ctx, "beta", 1, index.QueryConfig{})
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
	result, err = loaded.Search(ctx, "beta", 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for _, hit := range result.Hits {
		if hit.DocID == "beta" {
			t.Fatalf("loaded Search() includes unsaved document: %+v", result.Hits)
		}
	}
}

func persistenceDocument(id string) document.Document {
	return document.Document{
		ID: document.ID(id),
		Fields: map[string]document.FieldData{
			document.DefaultField: {Text: id},
		},
	}
}

func stageTestDocument(
	ctx context.Context,
	idx *index.Index,
	docID document.ID,
	embedding []float32,
) error {
	return idx.AddDocument(ctx, docID, []index.ChunkEmbedding{{
		Ref: index.Ref{
			ID:      index.ChunkID(docID + "-chunk"),
			DocID:   docID,
			Field:   document.DefaultField,
			EndByte: 1,
		},
		Embedding: embedding,
	}})
}

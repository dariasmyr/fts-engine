package index

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
)

func testSnapshot(t *testing.T, ctx context.Context, idx Index) indexSnapshot {
	t.Helper()
	snapshot, err := capture(ctx, idx)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func TestStoreStagingDoesNotPublish(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	store := testStore(t, root)
	idx := store.Index()
	before := store.Status().Generation
	if err := stageTestDocument(ctx, idx, "pending", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	if _, err := capture(ctx, idx); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("indexSnapshot() error = %v, want ErrPendingMutations", err)
	}
	reopened := openTestRoot(t, root)
	if reopened.Status().Generation != before || reopened.Index().Statistics().Documents != 0 {
		t.Fatal("staged document was published before Commit")
	}
}

func TestStoreCommitFailureBeforeCurrentKeepsMutationPending(t *testing.T) {
	t.Parallel()

	ctx, root := t.Context(), t.TempDir()
	store := testStore(t, root)
	idx := store.Index()
	if err := stageTestDocument(ctx, idx, "baseline", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	err := idx.Commit(ctx)
	previous := store.Status().Generation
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
	store.state.cfg.checkpoints = cfg.checkpoints
	if err := idx.Commit(ctx); !errors.Is(err, failed) {
		t.Fatalf("Commit() error = %v, want injected failure", err)
	}
	if _, err := capture(ctx, idx); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("indexSnapshot() error = %v, want ErrPendingMutations", err)
	}
	result, err := idx.Search(ctx, [][]float32{{3, 4}}, 2, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "baseline" {
		t.Fatalf("Search() after failure hits = %+v, want only baseline", result.Hits)
	}
	loaded, err := readFixture(ctx, root, fixtureReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := capture(ctx, loaded.Index)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Generation != previous || metadata.Revision.IndexVersion != 1 {
		t.Fatalf("loaded generation/revision = %d/%d, want %d/1", loaded.Generation.ID, metadata.Revision.IndexVersion, previous.ID)
	}
	store.state.cfg.checkpoints = checkpoints{}
	if err := idx.Commit(ctx); err != nil {
		t.Fatalf("public retry failed: %v", err)
	}
	committed, err := capture(ctx, idx)
	if err != nil {
		t.Fatal(err)
	}
	if committed.Revision.IndexVersion != 2 {
		t.Fatalf("revision after retry = %d, want 2", committed.Revision.IndexVersion)
	}
}

func TestStoreCommitIndeterminatePublishesCandidate(t *testing.T) {
	t.Parallel()

	ctx, root := t.Context(), t.TempDir()
	store := testStore(t, root)
	idx := store.Index()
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
	store.state.cfg.checkpoints = cfg.checkpoints
	err = idx.Commit(ctx)
	generation := store.Status().Generation
	if !errors.Is(err, ErrIndeterminate) || generation.ID != 1 || store.Status().State != StoreIndeterminate {
		t.Fatalf("Commit() = (%+v, %v), want last confirmed generation and ErrIndeterminate", generation, err)
	}
	loaded, err := readFixture(ctx, root, fixtureReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Generation.ID != 2 {
		t.Fatalf("loaded generation = %d, want 2", loaded.Generation.ID)
	}
	for _, view := range []struct {
		name string
		idx  Index
	}{
		{name: "in-memory", idx: idx},
		{name: "loaded", idx: loaded.Index},
	} {
		metadata, err := capture(ctx, view.idx)
		if err != nil {
			t.Fatalf("%s indexSnapshot(): %v", view.name, err)
		}
		if metadata.Revision.IndexVersion != 1 {
			t.Fatalf("%s revision = %d, want 1", view.name, metadata.Revision.IndexVersion)
		}
		result, err := view.idx.Search(ctx, [][]float32{{3, 4}}, 1, QueryConfig{})
		if err != nil {
			t.Fatalf("%s Search(): %v", view.name, err)
		}
		if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "candidate" {
			t.Fatalf("%s Search() hits = %+v, want candidate", view.name, result.Hits)
		}
	}
}

func TestStoreCommitPersistsPendingRevision(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	store := testStore(t, root)
	idx := store.Index()
	if err := stageTestDocument(ctx, idx, "committed", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	err := idx.Commit(ctx)
	generation := store.Status().Generation
	if err != nil {
		t.Fatal(err)
	}
	if generation.ID != 2 {
		t.Fatalf("generation = %d, want 2", generation.ID)
	}

	loadedResult, err := readFixture(ctx, root, fixtureReadOptions{})
	loaded, loadedGeneration := loadedResult.Index, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if loadedGeneration.ID != generation.ID {
		t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, generation.ID)
	}
	indexMetadata, err := capture(ctx, loaded)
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

func TestStoreNoOpCommitPreservesGenerationAndSegment(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	store := testStore(t, root)
	idx := store.Index()
	if err := stageTestDocument(ctx, idx, "doc", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}

	err := idx.Commit(ctx)
	first := store.Status().Generation
	if err != nil {
		t.Fatal(err)
	}
	objectsBefore, err := os.ReadDir(storage.NewLayout(root).Segments)
	if err != nil {
		t.Fatal(err)
	}

	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if second := store.Status().Generation; second != first {
		t.Fatalf("no-op changed generation from %v to %v", first, second)
	}
	objectsAfter, err := os.ReadDir(storage.NewLayout(root).Segments)
	if err != nil {
		t.Fatal(err)
	}
	if len(objectsBefore) != 1 || len(objectsAfter) != 1 || objectsBefore[0].Name() != objectsAfter[0].Name() {
		t.Fatalf("segment objects changed: %v -> %v", objectsBefore, objectsAfter)
	}

	reopened := openTestRoot(t, root)
	if reopened.Status().Generation != first {
		t.Fatal("no-op replaced CURRENT")
	}
	indexMetadata, err := capture(ctx, reopened.Index())
	if err != nil {
		t.Fatal(err)
	}
	if indexMetadata.Revision.IndexVersion != 1 {
		t.Fatalf("loaded revision = %d, want 1", indexMetadata.Revision.IndexVersion)
	}
}

func TestStoreCommitBlocksMutationUntilPersistenceCompletes(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store := testStore(t, root)
	idx := store.Index()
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
		store.state.cfg.checkpoints = cfg.checkpoints
		err := idx.Commit(ctx)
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
		QueryConfig{},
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
		QueryConfig{},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "captured" {
		t.Fatalf("Search() after save returned hits %+v, want captured", result.Hits)
	}
	if _, err := capture(ctx, idx); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("writeFixture() error = %v, want pending mutation", err)
	}

	loadedResult, err := readFixture(ctx, root, fixtureReadOptions{})
	loaded := loadedResult.Index
	if err != nil {
		t.Fatal(err)
	}
	indexMetadata, err := capture(ctx, loaded)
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

func stageTestDocument(
	ctx context.Context,
	idx Index,
	docID document.ID,
	embedding []float32,
) error {
	return idx.AddDocument(ctx, docID, []ChunkEmbedding{{
		Ref: Ref{
			ID:      ChunkID(docID + "-chunk"),
			DocID:   docID,
			Field:   document.DefaultField,
			EndByte: 1,
		},
		Embedding: embedding,
	}})
}

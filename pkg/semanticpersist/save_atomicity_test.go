package semanticpersist

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

func TestSaveRejectsIndependentIndexLineage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	first := newTestIndex(t)
	addTestSegmentWithVector(t, ctx, first, []float32{1, 2})
	generation := saveTestGenerations(t, ctx, root, first, 1)[0]

	second := newTestIndex(t)
	addTestSegmentWithVector(t, ctx, second, []float32{9, 8})
	if _, err := Save(ctx, root, second, SaveOptions{ExpectedCurrentGeneration: &generation}); !errors.Is(err, ErrIndexIdentityMismatch) {
		t.Fatalf("Save() error = %v, want ErrIndexIdentityMismatch", err)
	}

	loadedResult, err := Load(ctx, root, LoadOptions{})
	loaded, loadedGeneration := loadedResult.Index, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if loadedGeneration.ID != generation.ID {
		t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, generation.ID)
	}
	_, segmentIndexes, err := loaded.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]float32, 2)
	if err := segmentIndexes[0].Matrix().ReadInto(ctx, 0, got); err != nil {
		t.Fatal(err)
	}
	if got[0] != 1 || got[1] != 2 {
		t.Fatalf("loaded vector = %v, want [1 2]", got)
	}
}

func TestSaveChecksExpectedGenerationBeforeSegmentObjects(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	saveTestGenerations(t, ctx, root, idx, 1)

	l := storagefiles.NewLayout(root)
	entries, err := os.ReadDir(l.Segments)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("segment objects = %d, want 1", len(entries))
	}
	if err := os.WriteFile(filepath.Join(l.Segments, entries[0].Name(), vectorsFileName), []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	_, err = Save(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &Generation{}})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Save() error = %v, want ErrStaleGeneration", err)
	}
}

func TestSaveWithStaleGenerationDoesNotCreateStorageRoot(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "store")
	_, err := Save(context.Background(), root, newTestIndex(t), SaveOptions{
		ExpectedCurrentGeneration: &Generation{ID: 1},
	})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Save() error = %v, want ErrStaleGeneration", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("storage root error = %v, want os.ErrNotExist", err)
	}
}

func TestSaveFailureBeforeCurrentReplacementKeepsPreviousGeneration(t *testing.T) {
	tests := []struct {
		name       string
		checkpoint storagefiles.Checkpoint
	}{
		{name: "write vectors", checkpoint: storagefiles.CheckpointWriteVectors},
		{name: "write graph", checkpoint: storagefiles.CheckpointWriteGraph},
		{name: "sync segment", checkpoint: storagefiles.CheckpointSyncSegment},
		{name: "rename segment", checkpoint: storagefiles.CheckpointRenameSegment},
		{name: "sync reused segments", checkpoint: storagefiles.CheckpointSyncReusedSegments},
		{name: "write state", checkpoint: storagefiles.CheckpointWriteState},
		{name: "write manifest", checkpoint: storagefiles.CheckpointWriteManifest},
		{name: "generation fsync", checkpoint: storagefiles.CheckpointSyncGeneration},
		{name: "rename generation", checkpoint: storagefiles.CheckpointRenameGeneration},
		{name: "write CURRENT", checkpoint: storagefiles.CheckpointWriteCurrent},
		{name: "CURRENT rename", checkpoint: storagefiles.CheckpointReplaceCurrent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			root := t.TempDir()
			idx := newTestIndex(t)
			addTestSegment(t, ctx, idx)
			generations := saveTestGenerations(t, ctx, root, idx, 1)
			previous := generations[0]
			addTestDocumentSegment(t, ctx, idx, "doc-2", []float32{3, 4})

			failed := errors.New("injected save failure")
			cfg, err := storagefiles.NewSettings(storagefiles.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.Checkpoints = testCheckpoints(saveFaultInjector{
				beforeStep: func(checkpoint storagefiles.Checkpoint) error {
					if checkpoint == tt.checkpoint {
						return failed
					}
					return nil
				},
			})
			_, err = saveCommitted(ctx, root, idx.CommittedData, nil, previous, cfg)
			if !errors.Is(err, failed) {
				t.Fatalf("saveCommitted() error = %v, want injected failure", err)
			}

			head, err := storage.NewCurrentFile(
				storagefiles.NewLayout(root),
				cfg,
			).Read(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if head.GenerationID != previous.ID {
				t.Fatalf("CURRENT generation = %d, want %d", head.GenerationID, previous.ID)
			}

			loadedGenerationResult, err := Load(ctx, root, LoadOptions{})
			loadedGeneration := loadedGenerationResult.Generation
			if err != nil {
				t.Fatalf("Load() after failed save: %v", err)
			}
			if loadedGeneration.ID != previous.ID {
				t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, previous.ID)
			}
		})
	}
}

func TestSaveRetrySkipsInstalledOrphanGeneration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	previous := saveTestGenerations(t, ctx, root, idx, 1)[0]

	failed := errors.New("after generation rename")
	cfg, err := storagefiles.NewSettings(storagefiles.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Checkpoints = testCheckpoints(saveFaultInjector{
		afterStep: func(checkpoint storagefiles.Checkpoint) error {
			if checkpoint == storagefiles.CheckpointRenameGeneration {
				return failed
			}
			return nil
		},
	})
	if _, err := saveCommitted(ctx, root, idx.CommittedData, nil, previous, cfg); !errors.Is(err, failed) {
		t.Fatalf("saveCommitted() error = %v, want injected failure", err)
	}

	next, err := Save(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &previous})
	if err != nil {
		t.Fatal(err)
	}
	if next.ID != previous.ID+2 {
		t.Fatalf("retry generation = %d, want %d", next.ID, previous.ID+2)
	}
}

func TestSaveFailureAfterCurrentReplacementIsIndeterminate(t *testing.T) {
	tests := []struct {
		name   string
		before storagefiles.Checkpoint
		after  storagefiles.Checkpoint
	}{
		{name: "after CURRENT replacement", after: storagefiles.CheckpointReplaceCurrent},
		{name: "before root sync", before: storagefiles.CheckpointSyncRoot},
		{name: "after root sync", after: storagefiles.CheckpointSyncRoot},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			root := t.TempDir()
			idx := newTestIndex(t)
			previous := saveTestGenerations(t, ctx, root, idx, 1)[0]

			failed := errors.New("injected committed failure")
			cfg, err := storagefiles.NewSettings(storagefiles.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.Checkpoints = testCheckpoints(saveFaultInjector{
				beforeStep: func(checkpoint storagefiles.Checkpoint) error {
					if checkpoint == tt.before {
						return failed
					}
					return nil
				},
				afterStep: func(checkpoint storagefiles.Checkpoint) error {
					if checkpoint == tt.after {
						return failed
					}
					return nil
				},
			})
			if _, err := saveCommitted(ctx, root, idx.CommittedData, nil, previous, cfg); !errors.Is(err, ErrIndeterminate) {
				t.Fatalf("saveCommitted() error = %v, want ErrIndeterminate", err)
			}
			generationResult, err := Load(ctx, root, LoadOptions{})
			generation := generationResult.Generation
			if err != nil {
				t.Fatal(err)
			}
			if generation.ID != previous.ID+1 {
				t.Fatalf("loaded generation = %d, want %d", generation.ID, previous.ID+1)
			}
		})
	}
}

func TestSaveRejectsExhaustedGenerationID(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	previous := saveTestGenerations(t, ctx, root, idx, 1)[0]
	if err := os.Mkdir(storagefiles.NewLayout(root).Generation(math.MaxUint64), 0o700); err != nil {
		t.Fatal(err)
	}

	if _, err := Save(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &previous}); !errors.Is(err, ErrGenerationExhausted) {
		t.Fatalf("Save() error = %v, want ErrGenerationExhausted", err)
	}
}

func addTestSegmentWithVector(t *testing.T, ctx context.Context, idx *index.Index, embedding []float32) {
	addTestDocumentSegment(t, ctx, idx, "doc", embedding)
}

func addTestDocumentSegment(
	t *testing.T,
	ctx context.Context,
	idx *index.Index,
	docID fts.DocID,
	embedding []float32,
) {
	t.Helper()

	err := idx.AddDocument(ctx, docID, []index.ChunkEmbedding{{
		Ref: index.Ref{
			ID:      "chunk",
			DocID:   docID,
			Field:   fts.DefaultField,
			EndByte: 1,
		},
		Embedding: embedding,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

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
)

func TestExportRejectsIndependentIndexLineage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	first := newTestIndex(t)
	addTestSegmentWithVector(t, ctx, first, []float32{1, 2})
	generation := exportTestGenerations(t, ctx, root, first, 1)[0]

	second := newTestIndex(t)
	addTestSegmentWithVector(t, ctx, second, []float32{9, 8})
	if _, err := ExportTo(ctx, root, second, ExportOptions{ExpectedGeneration: &generation}); !errors.Is(err, ErrIndexIdentityMismatch) {
		t.Fatalf("ExportTo() error = %v, want ErrIndexIdentityMismatch", err)
	}

	loadedResult, err := Load(ctx, root, LoadOptions{})
	loaded, loadedGeneration := loadedResult.Index, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if loadedGeneration != generation {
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

func TestExportChecksExpectedGenerationBeforeSegmentObjects(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	exportTestGenerations(t, ctx, root, idx, 1)

	l := storage.NewLayout(root)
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

	_, err = ExportTo(ctx, root, idx, ExportOptions{ExpectedGeneration: &Generation{}})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("ExportTo() error = %v, want ErrStaleGeneration", err)
	}
}

func TestExportWithStaleGenerationDoesNotCreateStorageRoot(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "store")
	_, err := ExportTo(context.Background(), root, newTestIndex(t), ExportOptions{
		ExpectedGeneration: &Generation{ID: 1},
	})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("ExportTo() error = %v, want ErrStaleGeneration", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("storage root error = %v, want os.ErrNotExist", err)
	}
}

func TestExportFailureBeforeCurrentReplacementKeepsPreviousGeneration(t *testing.T) {
	tests := []struct {
		name       string
		checkpoint storage.Checkpoint
	}{
		{name: "write vectors", checkpoint: storage.CheckpointWriteVectors},
		{name: "write graph", checkpoint: storage.CheckpointWriteGraph},
		{name: "sync segment", checkpoint: storage.CheckpointSyncSegment},
		{name: "rename segment", checkpoint: storage.CheckpointRenameSegment},
		{name: "sync reused segments", checkpoint: storage.CheckpointSyncReusedSegments},
		{name: "write state", checkpoint: storage.CheckpointWriteState},
		{name: "write manifest", checkpoint: storage.CheckpointWriteManifest},
		{name: "generation fsync", checkpoint: storage.CheckpointSyncGeneration},
		{name: "rename generation", checkpoint: storage.CheckpointRenameGeneration},
		{name: "write CURRENT", checkpoint: storage.CheckpointWriteCurrent},
		{name: "CURRENT rename", checkpoint: storage.CheckpointReplaceCurrent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			root := t.TempDir()
			idx := newTestIndex(t)
			addTestSegment(t, ctx, idx)
			generations := exportTestGenerations(t, ctx, root, idx, 1)
			previous := generations[0]
			addTestDocumentSegment(t, ctx, idx, "doc-2", []float32{3, 4})

			failed := errors.New("injected save failure")
			cfg, err := storage.NewSettings(storage.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.Checkpoints = testCheckpoints(exportFaultInjector{
				beforeStep: func(checkpoint storage.Checkpoint) error {
					if checkpoint == tt.checkpoint {
						return failed
					}
					return nil
				},
			})
			_, err = exportCommitted(ctx, root, idx.CommittedData, nil, previous.ID, cfg)
			if !errors.Is(err, failed) {
				t.Fatalf("exportCommitted() error = %v, want injected failure", err)
			}

			head, err := storage.NewCurrentFile(
				storage.NewLayout(root),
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
			if loadedGeneration != previous {
				t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, previous.ID)
			}
		})
	}
}

func TestExportRetrySkipsInstalledOrphanGeneration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	previous := exportTestGenerations(t, ctx, root, idx, 1)[0]

	failed := errors.New("after generation rename")
	cfg, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Checkpoints = testCheckpoints(exportFaultInjector{
		afterStep: func(checkpoint storage.Checkpoint) error {
			if checkpoint == storage.CheckpointRenameGeneration {
				return failed
			}
			return nil
		},
	})
	if _, err := exportCommitted(ctx, root, idx.CommittedData, nil, previous.ID, cfg); !errors.Is(err, failed) {
		t.Fatalf("exportCommitted() error = %v, want injected failure", err)
	}

	next, err := ExportTo(ctx, root, idx, ExportOptions{ExpectedGeneration: &previous})
	if err != nil {
		t.Fatal(err)
	}
	if next.ID != previous.ID+2 {
		t.Fatalf("retry generation = %d, want %d", next.ID, previous.ID+2)
	}
}

func TestExportFailureAfterCurrentReplacementIsIndeterminate(t *testing.T) {
	tests := []struct {
		name   string
		before storage.Checkpoint
		after  storage.Checkpoint
	}{
		{name: "after CURRENT replacement", after: storage.CheckpointReplaceCurrent},
		{name: "before root sync", before: storage.CheckpointSyncRoot},
		{name: "after root sync", after: storage.CheckpointSyncRoot},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			root := t.TempDir()
			idx := newTestIndex(t)
			previous := exportTestGenerations(t, ctx, root, idx, 1)[0]

			failed := errors.New("injected committed failure")
			cfg, err := storage.NewSettings(storage.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.Checkpoints = testCheckpoints(exportFaultInjector{
				beforeStep: func(checkpoint storage.Checkpoint) error {
					if checkpoint == tt.before {
						return failed
					}
					return nil
				},
				afterStep: func(checkpoint storage.Checkpoint) error {
					if checkpoint == tt.after {
						return failed
					}
					return nil
				},
			})
			if _, err := exportCommitted(ctx, root, idx.CommittedData, nil, previous.ID, cfg); !errors.Is(err, ErrIndeterminate) {
				t.Fatalf("exportCommitted() error = %v, want ErrIndeterminate", err)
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

func TestExportRejectsExhaustedGenerationID(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	previous := exportTestGenerations(t, ctx, root, idx, 1)[0]
	if err := os.Mkdir(storage.NewLayout(root).Generation(math.MaxUint64), 0o700); err != nil {
		t.Fatal(err)
	}

	if _, err := ExportTo(ctx, root, idx, ExportOptions{ExpectedGeneration: &previous}); !errors.Is(err, ErrGenerationExhausted) {
		t.Fatalf("ExportTo() error = %v, want ErrGenerationExhausted", err)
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

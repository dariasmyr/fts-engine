package semanticpersist

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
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
		checkpoint storage.Checkpoint
	}{
		{name: "write vectors", checkpoint: storage.CheckpointWriteVectors},
		{name: "write graph", checkpoint: storage.CheckpointWriteGraph},
		{name: "sync segment", checkpoint: storage.CheckpointSyncSegment},
		{name: "rename segment", checkpoint: storage.CheckpointRenameSegment},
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
			generations := saveTestGenerations(t, ctx, root, idx, 1)
			previous := generations[0]
			addTestDocumentSegment(t, ctx, idx, "doc-2", []float32{3, 4})

			failed := errors.New("injected save failure")
			cfg, err := storage.NewSettings(storage.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.Checkpoints = testCheckpoints(saveFaultInjector{
				beforeStep: func(checkpoint storage.Checkpoint) error {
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

			head, err := readTestCurrentHead(ctx, root, cfg)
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

func TestSaveCancellationDuringStateWriteKeepsPreviousGeneration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	previous := saveTestGenerations(t, ctx, root, idx, 1)[0]
	addTestDocumentSegment(t, ctx, idx, fts.DocID(strings.Repeat("d", 80<<10)), []float32{3, 4})

	layout := storage.NewLayout(root)
	before, err := os.ReadFile(layout.Current)
	if err != nil {
		t.Fatal(err)
	}
	saveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var statePath string
	var bytesWritten int64
	var started bool
	wrapped := stateWriteContext{Context: saveCtx, check: func() {
		if !started || bytesWritten != 0 {
			return
		}
		info, err := os.Stat(statePath)
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if bytesWritten = info.Size(); bytesWritten != 0 {
			cancel()
		}
	}}
	cfg, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Checkpoints = storage.NewCheckpoints(func(step storage.Checkpoint) error {
		if step == storage.CheckpointWriteState {
			dirs, err := filepath.Glob(filepath.Join(layout.Generations, ".tmp-gen-*"))
			if err != nil || len(dirs) != 1 {
				t.Fatalf("generation temporary directories = %v, %v", dirs, err)
			}
			statePath = filepath.Join(dirs[0], storage.MetadataFileName)
			started = true
		}
		return nil
	}, nil)
	if generation, err := saveCommitted(wrapped, root, idx.CommittedData, nil, previous, cfg); !errors.Is(err, context.Canceled) || generation != (Generation{}) || bytesWritten == 0 {
		t.Fatalf("Save = %+v, %v after %d bytes; want cancellation during state write", generation, err, bytesWritten)
	}
	after, err := os.ReadFile(layout.Current)
	if err != nil || string(after) != string(before) {
		t.Fatalf("CURRENT changed: %x -> %x, %v", before, after, err)
	}
	entries, err := os.ReadDir(layout.Generations)
	if err != nil || len(entries) != 1 {
		t.Fatalf("generation directory not cleaned up: %v, %v", entries, err)
	}
}

type stateWriteContext struct {
	context.Context
	check func()
}

func (c stateWriteContext) Err() error {
	c.check()
	return c.Context.Err()
}

func TestSaveRetrySkipsInstalledOrphanGeneration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	previous := saveTestGenerations(t, ctx, root, idx, 1)[0]

	failed := errors.New("after generation rename")
	cfg, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Checkpoints = testCheckpoints(saveFaultInjector{
		afterStep: func(checkpoint storage.Checkpoint) error {
			if checkpoint == storage.CheckpointRenameGeneration {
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
			previous := saveTestGenerations(t, ctx, root, idx, 1)[0]

			failed := errors.New("injected committed failure")
			cfg, err := storage.NewSettings(storage.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.Checkpoints = testCheckpoints(saveFaultInjector{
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
	if err := os.Mkdir(storage.NewLayout(root).Generation(math.MaxUint64), 0o700); err != nil {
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

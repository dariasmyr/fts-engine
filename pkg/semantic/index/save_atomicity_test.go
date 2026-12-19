package index

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestSaveRejectsIndependentIndexLineage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	first := newStoreTestIndex(t)
	addTestSegmentWithVector(t, ctx, first, []float32{1, 0})
	generation := saveTestGenerations(t, ctx, root, first, 1)[0]

	second := newStoreTestIndex(t)
	addTestSegmentWithVector(t, ctx, second, []float32{9, 8})
	if _, err := writeFixture(ctx, root, second, fixtureOptions{ExpectedCurrentGeneration: &generation}); !errors.Is(err, ErrIndexIdentityMismatch) {
		t.Fatalf("writeFixture() error = %v, want ErrIndexIdentityMismatch", err)
	}

	loadedResult, err := readFixture(ctx, root, fixtureReadOptions{})
	loaded, loadedGeneration := loadedResult.Index, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if loadedGeneration.ID != generation.ID {
		t.Fatalf("loaded generation = %d, want %d", loadedGeneration.ID, generation.ID)
	}
	snapshot, err := capture(ctx, loaded)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]float32, 2)
	if err := snapshot.Segments[0].Index.Vectors().(*vector.Float32Matrix).ReadInto(ctx, 0, got); err != nil {
		t.Fatal(err)
	}
	if got[0] != 1 || got[1] != 0 {
		t.Fatalf("loaded vector = %v, want [1 0]", got)
	}
}

func TestSaveChecksExpectedGenerationBeforeSegmentObjects(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newStoreTestIndex(t)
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

	_, err = writeFixture(ctx, root, idx, fixtureOptions{ExpectedCurrentGeneration: &Generation{}})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("writeFixture() error = %v, want ErrStaleGeneration", err)
	}
}

func TestSaveWithStaleGenerationDoesNotCreateStorageRoot(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "store")
	_, err := writeFixture(context.Background(), root, newStoreTestIndex(t), fixtureOptions{
		ExpectedCurrentGeneration: &Generation{ID: 1},
	})
	if !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("writeFixture() error = %v, want ErrStaleGeneration", err)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("storage root error = %v, want os.ErrNotExist", err)
	}
}

func TestSaveFailureBeforeCurrentReplacementKeepsPreviousGeneration(t *testing.T) {
	tests := []struct {
		name       string
		checkpoint checkpoint
	}{
		{name: "write vectors", checkpoint: checkpointWriteVectors},
		{name: "write graph", checkpoint: checkpointWriteGraph},
		{name: "sync segment", checkpoint: checkpointSyncSegment},
		{name: "rename segment", checkpoint: checkpointRenameSegment},
		{name: "write state", checkpoint: checkpointWriteState},
		{name: "write manifest", checkpoint: checkpointWriteManifest},
		{name: "generation fsync", checkpoint: checkpointSyncGeneration},
		{name: "rename generation", checkpoint: checkpointRenameGeneration},
		{name: "write CURRENT", checkpoint: checkpointWriteCurrent},
		{name: "CURRENT rename", checkpoint: checkpointReplaceCurrent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			root := t.TempDir()
			idx := newStoreTestIndex(t)
			addTestSegment(t, ctx, idx)
			generations := saveTestGenerations(t, ctx, root, idx, 1)
			previous := generations[0]
			addTestDocumentSegment(t, ctx, idx, "doc-2", []float32{3, 4})

			failed := errors.New("injected save failure")
			cfg, err := newSettings(Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.checkpoints = checkpoints{
				beforeStep: func(checkpoint checkpoint) error {
					if checkpoint == tt.checkpoint {
						return failed
					}
					return nil
				},
			}
			_, err = saveSnapshot(ctx, root, testSnapshot(t, ctx, idx), nil, previous, cfg)
			if !errors.Is(err, failed) {
				t.Fatalf("saveSnapshot() error = %v, want injected failure", err)
			}

			head, err := readTestCurrent(ctx, root, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if head.GenerationID != previous.ID {
				t.Fatalf("CURRENT generation = %d, want %d", head.GenerationID, previous.ID)
			}

			loadedGenerationResult, err := readFixture(ctx, root, fixtureReadOptions{})
			loadedGeneration := loadedGenerationResult.Generation
			if err != nil {
				t.Fatalf("readFixture() after failed save: %v", err)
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
	idx := newStoreTestIndex(t)
	addTestSegment(t, ctx, idx)
	previous := saveTestGenerations(t, ctx, root, idx, 1)[0]
	addTestDocumentSegment(t, ctx, idx, document.ID(strings.Repeat("d", 80<<10)), []float32{3, 4})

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
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.checkpoints = newCheckpoints(func(step checkpoint) error {
		if step == checkpointWriteState {
			dirs, err := filepath.Glob(filepath.Join(layout.Generations, ".tmp-gen-*"))
			if err != nil || len(dirs) != 1 {
				t.Fatalf("generation temporary directories = %v, %v", dirs, err)
			}
			statePath = filepath.Join(dirs[0], metadataFileName)
			started = true
		}
		return nil
	}, nil)
	if generation, err := saveSnapshot(wrapped, root, testSnapshot(t, wrapped, idx), nil, previous, cfg); !errors.Is(err, context.Canceled) || generation != (Generation{}) || bytesWritten == 0 {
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
	idx := newStoreTestIndex(t)
	addTestSegment(t, ctx, idx)
	previous := saveTestGenerations(t, ctx, root, idx, 1)[0]

	failed := errors.New("after generation rename")
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	cfg.checkpoints = checkpoints{
		afterStep: func(checkpoint checkpoint) error {
			if checkpoint == checkpointRenameGeneration {
				return failed
			}
			return nil
		},
	}
	if _, err := saveSnapshot(ctx, root, testSnapshot(t, ctx, idx), nil, previous, cfg); !errors.Is(err, failed) {
		t.Fatalf("saveSnapshot() error = %v, want injected failure", err)
	}

	next, err := writeFixture(ctx, root, idx, fixtureOptions{ExpectedCurrentGeneration: &previous})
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
		before checkpoint
		after  checkpoint
	}{
		{name: "after CURRENT replacement", after: checkpointReplaceCurrent},
		{name: "before root sync", before: checkpointSyncRoot},
		{name: "after root sync", after: checkpointSyncRoot},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			root := t.TempDir()
			idx := newStoreTestIndex(t)
			previous := saveTestGenerations(t, ctx, root, idx, 1)[0]

			failed := errors.New("injected committed failure")
			cfg, err := newSettings(Limits{})
			if err != nil {
				t.Fatal(err)
			}
			cfg.checkpoints = checkpoints{
				beforeStep: func(checkpoint checkpoint) error {
					if checkpoint == tt.before {
						return failed
					}
					return nil
				},
				afterStep: func(checkpoint checkpoint) error {
					if checkpoint == tt.after {
						return failed
					}
					return nil
				},
			}
			if _, err := saveSnapshot(ctx, root, testSnapshot(t, ctx, idx), nil, previous, cfg); !errors.Is(err, ErrIndeterminate) {
				t.Fatalf("saveSnapshot() error = %v, want ErrIndeterminate", err)
			}
			generationResult, err := readFixture(ctx, root, fixtureReadOptions{})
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
	idx := newStoreTestIndex(t)
	previous := saveTestGenerations(t, ctx, root, idx, 1)[0]
	if err := os.Mkdir(storage.NewLayout(root).Generation(math.MaxUint64), 0o700); err != nil {
		t.Fatal(err)
	}

	if _, err := writeFixture(ctx, root, idx, fixtureOptions{ExpectedCurrentGeneration: &previous}); !errors.Is(err, ErrGenerationExhausted) {
		t.Fatalf("writeFixture() error = %v, want ErrGenerationExhausted", err)
	}
}

func addTestSegmentWithVector(t *testing.T, ctx context.Context, idx Index, embedding []float32) {
	addTestDocumentSegment(t, ctx, idx, "doc", embedding)
}

func addTestDocumentSegment(
	t *testing.T,
	ctx context.Context,
	idx Index,
	docID document.ID,
	embedding []float32,
) {
	t.Helper()

	err := idx.AddDocument(ctx, docID, []ChunkEmbedding{{
		Ref: Ref{
			ID:      "chunk",
			DocID:   docID,
			Field:   document.DefaultField,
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

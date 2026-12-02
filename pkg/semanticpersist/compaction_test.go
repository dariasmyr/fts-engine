package semanticpersist

import (
	"errors"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
)

func TestCompactAndSavePublishesSelectedSegments(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	idx, first := setupCompactionSave(t, root)
	base := idx.View()
	before, oldGraphs, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ids := []index.SegmentID{before.Segments[1].ID, before.Segments[0].ID}
	next, err := CompactAndSave(ctx, root, idx, CompactAndSaveOptions{
		SaveOptions: SaveOptions{ExpectedCurrentGeneration: &first},
		SegmentIDs:  ids,
	})
	if err != nil || next.ID != first.ID+1 || idx.View() == base {
		t.Fatalf("CompactAndSave() = %+v, %v; want a new published generation", next, err)
	}
	metadata, graphs, err := idx.CommittedData(ctx)
	if err != nil || len(graphs) != 2 || graphs[1] != oldGraphs[2] {
		t.Fatalf("compaction did not preserve the unselected graph: %d graphs, %v", len(graphs), err)
	}
	loaded, err := Load(ctx, root, LoadOptions{})
	if err != nil || loaded.Generation != next {
		t.Fatalf("Load() = generation %+v, %v; want %+v", loaded.Generation, err, next)
	}
	diskMetadata, _, err := loaded.Index.CommittedData(ctx)
	if err != nil || !reflect.DeepEqual(diskMetadata, metadata) {
		t.Fatalf("RAM and disk metadata differ: %v", err)
	}
	query := [][]float32{{3, 4}}
	want, err := idx.Search(ctx, query, 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := loaded.Index.Search(ctx, query, 2, index.QueryConfig{})
	if err != nil || len(got.Hits) != 2 || !reflect.DeepEqual(got.Hits, want.Hits) {
		t.Fatalf("RAM and disk search hits differ: %+v, %+v, %v", want.Hits, got.Hits, err)
	}
	if _, err := Prune(ctx, root, PruneOptions{RetainGenerations: 2}); err != nil {
		t.Fatal(err)
	}
	if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: first}); err != nil {
		t.Fatalf("could not restore the retained pre-compaction generation: %v", err)
	}
	loaded, err = Load(ctx, root, LoadOptions{})
	if err != nil || loaded.Generation != first || loaded.Index.Statistics().Segments != 3 {
		t.Fatalf("recovery from retained generation = %+v, %v", loaded.Generation, err)
	}
}

func TestCompactAndSaveFaultsAroundCurrent(t *testing.T) {
	t.Parallel()
	for _, afterReplace := range []bool{false, true} {
		name := "before replace"
		if afterReplace {
			name = "after replace"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, root := t.Context(), t.TempDir()
			idx, first := setupCompactionSave(t, root)
			base := idx.View()
			cfg, err := storage.NewSettings(storage.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected CURRENT failure")
			var vectors, graphs, reused int
			cfg.Checkpoints = storage.NewCheckpoints(func(step storage.Checkpoint) error {
				switch step {
				case storage.CheckpointWriteVectors:
					vectors++
				case storage.CheckpointWriteGraph:
					graphs++
				case storage.CheckpointVerifyReusedSegment:
					reused++
				case storage.CheckpointReplaceCurrent:
					if idx.View() != base {
						t.Fatal("compaction became searchable before CURRENT replacement")
					}
					if !afterReplace {
						return injected
					}
				}
				return nil
			}, func(step storage.Checkpoint) error {
				if afterReplace && step == storage.CheckpointReplaceCurrent {
					return injected
				}
				return nil
			})

			gen, err := compactAndSave(ctx, root, idx, CompactAndSaveOptions{
				SaveOptions: SaveOptions{ExpectedCurrentGeneration: &first},
				SegmentIDs:  []index.SegmentID{1, 2},
			}, cfg)
			wantErr, wantGeneration, wantSegments := injected, first, 3
			if afterReplace {
				wantErr, wantGeneration, wantSegments = ErrIndeterminate, Generation{ID: first.ID + 1}, 2
			}
			if !errors.Is(err, wantErr) || gen != (Generation{}) || (idx.View() != base) != afterReplace {
				t.Fatalf("CompactAndSave() = %+v, %v; want %v and publish=%t", gen, err, wantErr, afterReplace)
			}
			if vectors != 1 || graphs != 1 || reused != 1 {
				t.Fatalf("writes/reuse = %d/%d/%d, want 1/1/1", vectors, graphs, reused)
			}
			loaded, err := Load(ctx, root, LoadOptions{})
			if err != nil || loaded.Generation != wantGeneration || loaded.Index.Statistics().Segments != wantSegments {
				t.Fatalf("Load() = generation %+v, %v; want %+v with %d segments", loaded.Generation, err, wantGeneration, wantSegments)
			}
		})
	}
}

func TestCompactAndSaveDefaultsToFullCompaction(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	idx, first := setupCompactionSave(t, root)
	next, err := CompactAndSave(ctx, root, idx, CompactAndSaveOptions{
		SaveOptions: SaveOptions{ExpectedCurrentGeneration: &first},
	})
	if err != nil || next.ID != first.ID+1 || idx.Statistics().Segments != 1 {
		t.Fatalf("full CompactAndSave() = %+v, %v; want a new single-segment generation", next, err)
	}
	loaded, err := Load(ctx, root, LoadOptions{})
	if err != nil || loaded.Generation != next || loaded.Index.Statistics().Segments != 1 {
		t.Fatalf("Load() = generation %+v, %v; want %+v with one segment", loaded.Generation, err, next)
	}
}

func TestCompactAndSaveNoOpStillChecksGeneration(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	idx, first := setupCompactionSave(t, root)
	base := idx.View()
	options := CompactAndSaveOptions{
		SaveOptions: SaveOptions{ExpectedCurrentGeneration: &first},
		SegmentIDs:  []index.SegmentID{},
	}
	next, err := CompactAndSave(ctx, root, idx, options)
	if err != nil || next.ID != first.ID+1 || idx.View() != base {
		t.Fatalf("no-op CompactAndSave() = %+v, %v; want a new generation of the unchanged view", next, err)
	}
	if _, err := CompactAndSave(ctx, root, idx, options); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("stale no-op CompactAndSave() = %v, want ErrStaleGeneration", err)
	}
	if err := stageTestDocument(ctx, idx, "pending", []float32{8, 8}); err != nil {
		t.Fatal(err)
	}
	options.ExpectedCurrentGeneration = &next
	options.SegmentIDs = []index.SegmentID{1, 2}
	if _, err := CompactAndSave(ctx, root, idx, options); !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("CompactAndSave() with pending mutations = %v, want ErrPendingMutations", err)
	}
}

func setupCompactionSave(t *testing.T, root string) (*index.Index, Generation) {
	t.Helper()
	idx := newTestIndex(t)
	addTestDocumentSegment(t, t.Context(), idx, "first", []float32{1, 2})
	addTestDocumentSegment(t, t.Context(), idx, "second", []float32{3, 4})
	addTestDocumentSegment(t, t.Context(), idx, "third", []float32{5, 6})
	return idx, saveTestGenerations(t, t.Context(), root, idx, 1)[0]
}

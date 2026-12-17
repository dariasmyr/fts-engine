package persistence

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestCompactAndSaveInt8UsesOriginalFloat32Rows(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	src := newTestIndex(t)
	addTestDocumentSegment(t, ctx, src, "first", []float32{1, 0.317})
	addTestDocumentSegment(t, ctx, src, "stale", []float32{2, -3})
	addTestDocumentSegment(t, ctx, src, "last", []float32{-4, 1.137})
	if err := src.DeleteDocument(ctx, "stale"); err != nil {
		t.Fatal(err)
	}
	if err := src.Commit(ctx, nil); err != nil {
		t.Fatal(err)
	}
	gen := saveTestGenerations(t, ctx, root, src, 1)[0]
	loaded, err := Load(ctx, root, LoadOptions{Representation: vector.Int8})
	if err != nil {
		t.Fatal(err)
	}
	next, err := CompactAndSave(ctx, root, loaded.Index, CompactAndSaveOptions{SaveOptions: SaveOptions{ExpectedCurrentGeneration: &gen}})
	if err != nil {
		t.Fatal(err)
	}
	ram := testSnapshot(t, ctx, loaded.Index)
	if len(ram.Segments) != 1 || ram.Segments[0].Index.Len() != 2 {
		t.Fatal("expected one segment containing both live rows")
	}
	if _, ok := ram.Segments[0].Index.Vectors().(*vector.Int8Matrix); !ok {
		t.Fatal("compaction changed the search representation")
	}
	disk, err := Load(ctx, root, LoadOptions{})
	if err != nil || disk.Generation != next {
		t.Fatalf("reload: %v, %v", disk.Generation, err)
	}
	if _, err := src.Compact(ctx, index.CompactOptions{}); err != nil {
		t.Fatal(err)
	}
	// Serialize both matrices: equality of the SVEC hashes covers every
	// float32 bit, row order, and the omission of the deleted document.
	hash := func(idx *index.Index) vector.FileRef {
		t.Helper()
		rows := testSnapshot(t, ctx, idx).Segments[0].Index.Vectors().(*vector.Float32Matrix)
		ref, err := encodeVectors(ctx, DefaultLimits(), io.Discard, rows)
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	if hash(disk.Index) != hash(src) {
		t.Fatal("persisted vectors differ from direct Float32 compaction")
	}
}

func TestCompactAndSavePublishesSelectedSegments(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	idx, first := setupCompactionSave(t, root)
	base := idx.View()
	before, err := idx.Snapshot(ctx)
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
	after, err := idx.Snapshot(ctx)
	if err != nil || len(after.Segments) != 2 || after.Segments[1].Index != before.Segments[2].Index {
		t.Fatalf("compaction did not preserve the unselected graph: %d graphs, %v", len(after.Segments), err)
	}
	loaded, err := Load(ctx, root, LoadOptions{})
	if err != nil || loaded.Generation != next {
		t.Fatalf("Load() = generation %+v, %v; want %+v", loaded.Generation, err, next)
	}
	diskMetadata, err := loaded.Index.Snapshot(ctx)
	if err != nil || !reflect.DeepEqual(diskMetadata.Metadata(), after.Metadata()) {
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

func TestDurablePolicySkipsDiskAndKeepsReuse(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	_, gen := setupCompactionSave(t, root)
	cache := new(ReuseCache)
	loaded, err := Load(ctx, root, LoadOptions{Reuse: cache})
	if err != nil {
		t.Fatal(err)
	}
	entry := cache.generation.Load()
	missing := filepath.Join(root, "missing")
	opts := CompactAndSaveOptions{SaveOptions: SaveOptions{ExpectedCurrentGeneration: &Generation{ID: 99}, Reuse: cache}, Policy: &index.CompactionPolicy{}}
	got, err := CompactAndSave(ctx, missing, loaded.Index, opts)
	if err != nil || got.ID != 0 || cache.generation.Load() != entry {
		t.Fatalf("unexpected no-op: %v %v", got, err)
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	opts.Policy.MergeSegmentThreshold = 2
	old := loaded.Index.View()
	if _, err := CompactAndSave(ctx, root, loaded.Index, opts); !errors.Is(err, ErrStaleGeneration) || loaded.Index.View() != old {
		t.Fatalf("wrong stale-token handling: %v", err)
	}
	opts.ExpectedCurrentGeneration = &gen
	got, err = CompactAndSave(ctx, root, loaded.Index, opts)
	if err != nil || got.ID != gen.ID+1 || loaded.Index.Statistics().Segments != 2 {
		t.Fatalf("policy publication: %v %v", got, err)
	}
}

func TestDurableCleanupWhenMergeExceedsCap(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	idx := newTestIndex(t)
	for _, ids := range [][]document.ID{{"a", "b"}, {"c", "d"}} {
		for _, id := range ids {
			if err := stageTestDocument(ctx, idx, id, []float32{float32(id[0]-'a'), 1}); err != nil {
				t.Fatal(err)
			}
		}
		if err := idx.Commit(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []document.ID{"a", "c"} {
		if err := idx.DeleteDocument(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	gen, err := CommitAndSave(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	opts := CompactAndSaveOptions{SaveOptions: SaveOptions{ExpectedCurrentGeneration: &gen}, Policy: &index.CompactionPolicy{MergeSegmentThreshold: 2, StaleRowThreshold: 1, MaxRebuildRows: 1}}
	for pass := range 2 {
		old := idx.View()
		before := testSnapshot(t, ctx, idx)
		next, err := CompactAndSave(ctx, root, idx, opts)
		if err != nil || next.ID != gen.ID+1 {
			t.Fatalf("pass %d: generation %v, %v", pass, next, err)
		}
		gen = next
		after := testSnapshot(t, ctx, idx)
		if len(after.Segments) != 2 || after.Segments[1-pass].Index != before.Segments[1-pass].Index || after.Segments[pass].ID != before.Revision.NextSegmentID || after.Revision.NextSegmentID != before.Revision.NextSegmentID+1 || !reflect.DeepEqual(after.Segments[pass].Rows, before.Segments[pass].Rows[1:]) || idx.Statistics().StaleVectors != 1-pass {
			t.Fatalf("pass %d: wrong rebuilt rows, cursor or unchanged graph", pass)
		}
		loaded, err := Load(ctx, root, LoadOptions{})
		if err != nil || loaded.Generation != gen || !reflect.DeepEqual(testSnapshot(t, ctx, loaded.Index).Metadata(), after.Metadata()) {
			t.Fatalf("pass %d: reload mismatch: %v", pass, err)
		}
		for _, view := range []*index.IndexView{old, idx.View(), loaded.Index.View()} {
			for _, id := range []document.ID{"b", "d"} {
				r, err := view.Search(ctx, [][]float32{{float32(id[0]-'a'), 1}}, 1, index.QueryConfig{})
				if err != nil || len(r.Hits) != 1 || r.Hits[0].DocID != id {
					t.Fatalf("query %s: %+v, %v", id, r, err)
				}
			}
		}
	}
	if skip, err := CompactAndSave(ctx, root, idx, opts); err != nil || skip != (Generation{}) {
		t.Fatalf("after cleanup: %v, %v", skip, err)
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
			cfg, err := newSettings(Limits{})
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected CURRENT failure")
			var vectors, graphs, reused int
			cfg.checkpoints = newCheckpoints(func(step checkpoint) error {
				switch step {
				case checkpointWriteVectors:
					vectors++
				case checkpointWriteGraph:
					graphs++
				case checkpointVerifyReusedSegment:
					reused++
				case checkpointReplaceCurrent:
					if idx.View() != base {
						t.Fatal("compaction became searchable before CURRENT replacement")
					}
					if !afterReplace {
						return injected
					}
				}
				return nil
			}, func(step checkpoint) error {
				if afterReplace && step == checkpointReplaceCurrent {
					return injected
				}
				return nil
			})

			gen, err := compactWithCheckpoints(ctx, root, idx, []index.SegmentID{1, 2}, first, cfg)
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

func compactWithCheckpoints(ctx context.Context, root string, idx *index.Index, ids []index.SegmentID, expected Generation, cfg settings) (Generation, error) {
	var saved saveResult
	_, err := idx.Compact(ctx, index.CompactOptions{SegmentIDs: ids, BeforePublish: saved.beforePublish(ctx, root, nil, expected, &cfg, readCompactionBase)})
	return saved.result(err)
}

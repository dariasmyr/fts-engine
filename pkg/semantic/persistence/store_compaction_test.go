package persistence

import (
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

func TestStoreCompactInt8UsesOriginalFloat32Rows(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	src := newTestIndex(t)
	addTestDocumentSegment(t, ctx, src, "first", []float32{1, 0.317})
	addTestDocumentSegment(t, ctx, src, "stale", []float32{2, -3})
	addTestDocumentSegment(t, ctx, src, "last", []float32{-4, 1.137})
	if err := src.DeleteDocument(ctx, "stale"); err != nil {
		t.Fatal(err)
	}
	if err := src.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	gen := saveTestGenerations(t, ctx, root, src, 1)[0]
	store, err := Open(ctx, root, OpenOptions{Representation: vector.Int8})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Index().Compact(ctx, index.CompactOptions{}); err != nil {
		t.Fatal(err)
	}
	next := store.Status().Generation
	if next.ID != gen.ID+1 {
		t.Fatal(next)
	}
	ram := testSnapshot(t, ctx, store.Index())
	if len(ram.Segments) != 1 || ram.Segments[0].Index.Len() != 2 {
		t.Fatal("expected one segment containing both live rows")
	}
	if _, ok := ram.Segments[0].Index.Vectors().(*vector.Int8Matrix); !ok {
		t.Fatal("compaction changed the search representation")
	}
	disk, err := readFixture(ctx, root, fixtureReadOptions{})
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
		meta, err := vector.Write(ctx, io.Discard, rows, DefaultLimits().vectorFileLimits())
		ref := meta.FileRef
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	if hash(disk.Index) != hash(src) {
		t.Fatal("persisted vectors differ from direct Float32 compaction")
	}
}

func TestStoreCompactPublishesSelectedSegments(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	_, first := setupCompactionSave(t, root)
	store := openTestRoot(t, root)
	idx := store.Index()
	base := idx.View()
	before, err := idx.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ids := []index.SegmentID{before.Segments[1].ID, before.Segments[0].ID}
	_, err = idx.Compact(ctx, index.CompactOptions{
		SegmentIDs: ids,
	})
	next := store.Status().Generation
	if err != nil || next.ID != first.ID+1 || idx.View() == base {
		t.Fatalf("StoreCompact() = %+v, %v; want a new published generation", next, err)
	}
	after, err := idx.Snapshot(ctx)
	if err != nil || len(after.Segments) != 2 || after.Segments[1].Index != before.Segments[2].Index {
		t.Fatalf("compaction did not preserve the unselected graph: %d graphs, %v", len(after.Segments), err)
	}
	loaded, err := readFixture(ctx, root, fixtureReadOptions{})
	if err != nil || loaded.Generation != next {
		t.Fatalf("readFixture() = generation %+v, %v; want %+v", loaded.Generation, err, next)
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
	if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: first}); err != nil {
		t.Fatalf("could not restore the retained pre-compaction generation: %v", err)
	}
	loaded, err = readFixture(ctx, root, fixtureReadOptions{})
	if err != nil || loaded.Generation != first || loaded.Index.Statistics().Segments != 3 {
		t.Fatalf("recovery from retained generation = %+v, %v", loaded.Generation, err)
	}
}

func TestStoreCompactPolicySkipsDiskAndKeepsReuse(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	_, gen := setupCompactionSave(t, root)
	store := openTestRoot(t, root)
	entry := store.cache
	store.root = filepath.Join(root, "missing")
	opts := index.CompactOptions{Policy: &index.CompactionPolicy{}}
	if r, err := store.Index().Compact(ctx, opts); err != nil || r.Changed || entry == nil || store.cache != entry {
		t.Fatalf("no-op %v %v", r, err)
	}
	if _, err := os.Stat(store.root); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	store.root = root
	other := openTestRoot(t, root)
	opts.Policy.MergeSegmentThreshold = 2
	if r, err := store.Index().Compact(ctx, opts); err != nil || !r.Changed || store.Status().Generation.ID != gen.ID+1 || store.Index().Statistics().Segments != 2 {
		t.Fatalf("compact %v %v", r, err)
	}
	old := other.Index().View()
	if _, err := other.Index().Compact(ctx, opts); !errors.Is(err, ErrStaleGeneration) || other.Index().View() != old {
		t.Fatal(err)
	}
}

func TestStoreCompactCleanupWhenMergeExceedsCap(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	store := testStore(t, root)
	idx := store.Index()
	for _, ids := range [][]document.ID{{"a", "b"}, {"c", "d"}} {
		for _, id := range ids {
			if err := stageTestDocument(ctx, idx, id, []float32{float32(id[0] - 'a'), 1}); err != nil {
				t.Fatal(err)
			}
		}
		if err := idx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []document.ID{"a", "c"} {
		if err := idx.DeleteDocument(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	gen := store.Status().Generation
	opts := index.CompactOptions{Policy: &index.CompactionPolicy{MergeSegmentThreshold: 2, StaleRowThreshold: 1, MaxRebuildRows: 1}}
	for pass := range 2 {
		old := idx.View()
		before := testSnapshot(t, ctx, idx)
		_, err := idx.Compact(ctx, opts)
		next := store.Status().Generation
		if err != nil || next.ID != gen.ID+1 {
			t.Fatalf("pass %d: generation %v, %v", pass, next, err)
		}
		gen = next
		after := testSnapshot(t, ctx, idx)
		if len(after.Segments) != 2 || after.Segments[1-pass].Index != before.Segments[1-pass].Index || after.Segments[pass].ID != before.Revision.NextSegmentID || after.Revision.NextSegmentID != before.Revision.NextSegmentID+1 || !reflect.DeepEqual(after.Segments[pass].Rows, before.Segments[pass].Rows[1:]) || idx.Statistics().StaleVectors != 1-pass {
			t.Fatalf("pass %d: wrong rebuilt rows, cursor or unchanged graph", pass)
		}
		loaded, err := readFixture(ctx, root, fixtureReadOptions{})
		if err != nil || loaded.Generation != gen || !reflect.DeepEqual(testSnapshot(t, ctx, loaded.Index).Metadata(), after.Metadata()) {
			t.Fatalf("pass %d: reload mismatch: %v", pass, err)
		}
		for _, view := range []*index.IndexView{old, idx.View(), loaded.Index.View()} {
			for _, id := range []document.ID{"b", "d"} {
				r, err := view.Search(ctx, [][]float32{{float32(id[0] - 'a'), 1}}, 1, index.QueryConfig{})
				if err != nil || len(r.Hits) != 1 || r.Hits[0].DocID != id {
					t.Fatalf("query %s: %+v, %v", id, r, err)
				}
			}
		}
	}
	if skip, err := idx.Compact(ctx, opts); err != nil || skip.Changed || store.Status().Generation != gen {
		t.Fatalf("after cleanup: %v, %v", skip, err)
	}
}

func TestStoreCompactFaultsAroundCurrent(t *testing.T) {
	t.Parallel()
	for _, afterReplace := range []bool{false, true} {
		name := "before replace"
		if afterReplace {
			name = "after replace"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, root := t.Context(), t.TempDir()
			_, first := setupCompactionSave(t, root)
			store := openTestRoot(t, root)
			idx := store.Index()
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

			store.cfg.checkpoints = cfg.checkpoints
			gen, err := idx.Compact(ctx, index.CompactOptions{SegmentIDs: []index.SegmentID{1, 2}})
			wantErr, wantGeneration, wantSegments := injected, first, 3
			if afterReplace {
				wantErr, wantGeneration, wantSegments = ErrIndeterminate, Generation{ID: first.ID + 1}, 2
				wantGeneration.ManifestHash = testManifestHash(t, root, wantGeneration.ID)
			}
			if !errors.Is(err, wantErr) || gen.Changed != afterReplace || (idx.View() != base) != afterReplace {
				t.Fatalf("StoreCompact() = %+v, %v; want %v and publish=%t", gen, err, wantErr, afterReplace)
			}
			if vectors != 1 || graphs != 1 || reused != 1 {
				t.Fatalf("writes/reuse = %d/%d/%d, want 1/1/1", vectors, graphs, reused)
			}
			loaded, err := readFixture(ctx, root, fixtureReadOptions{})
			if err != nil || loaded.Generation != wantGeneration || loaded.Index.Statistics().Segments != wantSegments {
				t.Fatalf("readFixture() = generation %+v, %v; want %+v with %d segments", loaded.Generation, err, wantGeneration, wantSegments)
			}
		})
	}
}

func TestStoreCompactDefaultsToFullCompaction(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	_, first := setupCompactionSave(t, root)
	store := openTestRoot(t, root)
	idx := store.Index()
	_, err := idx.Compact(ctx, index.CompactOptions{})
	next := store.Status().Generation
	if err != nil || next.ID != first.ID+1 || idx.Statistics().Segments != 1 {
		t.Fatalf("full StoreCompact() = %+v, %v; want a new single-segment generation", next, err)
	}
	loaded, err := readFixture(ctx, root, fixtureReadOptions{})
	if err != nil || loaded.Generation != next || loaded.Index.Statistics().Segments != 1 {
		t.Fatalf("readFixture() = generation %+v, %v; want %+v with one segment", loaded.Generation, err, next)
	}
}

func TestStoreCompactNoOpSkipsGeneration(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	_, first := setupCompactionSave(t, root)
	store := openTestRoot(t, root)
	idx := store.Index()
	base := idx.View()
	options := index.CompactOptions{SegmentIDs: []index.SegmentID{}}
	if r, err := idx.Compact(ctx, options); err != nil || r.Changed || store.Status().Generation != first || idx.View() != base {
		t.Fatalf("no-op: %v %v", r, err)
	}
	if err := stageTestDocument(ctx, idx, "pending", []float32{8, 8}); err != nil {
		t.Fatal(err)
	}

	options.SegmentIDs = []index.SegmentID{1, 2}
	if _, err := idx.Compact(ctx, options); !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("StoreCompact() with pending mutations = %v, want ErrPendingMutations", err)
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

package index

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestDetachedIndexCannotPublishUnrelatedCanonicalRows(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	cfg := newStoreTestIndex(t).Config()
	cfg.Representation = vector.Int8
	owner, err := Create(ctx, root, cfg, CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	a := owner.Index()
	b, err := restore(ctx, testSnapshot(t, ctx, a))
	if err != nil {
		t.Fatal(err)
	}
	if err := stageTestDocument(ctx, a, "same", []float32{1, 0}); err != nil {
		t.Fatal(err)
	}
	err = a.Commit(ctx)
	gen := owner.Status().Generation
	if err != nil {
		t.Fatal(err)
	}
	if err := stageTestDocument(ctx, b, "same", []float32{0, 1}); err != nil {
		t.Fatal(err)
	}
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(testSnapshot(t, ctx, a).Metadata(), testSnapshot(t, ctx, b).Metadata()) {
		t.Fatal("expected identical lineage, IDs and metadata")
	}
	if err := stageTestDocument(ctx, b, "new", []float32{0, -1}); err != nil {
		t.Fatal(err)
	}
	if b.HasPersistence() {
		t.Fatal("detached restore inherited writer")
	}
	if err := b.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := Open(ctx, root, OpenOptions{Representation: vector.Int8})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := any(s).(interface {
		Save(context.Context, indexRevision, indexSnapshot) error
	}); ok {
		t.Fatal("Store exposes its writer")
	}
	if s.Status().Generation != gen {
		t.Fatal("foreign commit replaced CURRENT")
	}
	for idx, want := range map[Index]float64{b: 0, s.Index(): 1} {
		result, err := idx.Search(ctx, [][]float32{{0, 1}}, 1, QueryConfig{})
		if err != nil || len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "same" || math.Abs(result.Hits[0].BestChunkDistance-want) > 1e-6 {
			t.Fatal(result, err)
		}
	}
}

func TestStoreCanonicalCompactionSources(t *testing.T) {
	for _, repr := range []vector.Representation{vector.Float32, vector.Int8} {
		t.Run(fmt.Sprint(repr), func(t *testing.T) {
			ctx := t.Context()
			cfg := newStoreTestIndex(t).Config()
			cfg.Representation = repr
			s, err := Create(ctx, t.TempDir(), cfg, CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			idx := s.Index()
			values := [][]float32{{1, .317}, {-4, 1.137}, {.125, 2.1}, {.8, -1}, {3.31, .53}}
			counts := map[checkpoint]int{}
			s.state.cfg.checkpoints.afterStep = func(step checkpoint) error { counts[step]++; return nil }
			for n, id := range []document.ID{"a", "b", "c", "d"} {
				if err := stageTestDocument(ctx, idx, id, values[n]); err != nil {
					t.Fatal(err)
				}
				if err := idx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if counts[checkpointReadCanonical] != 0 {
				t.Fatal("new rows read SVEC")
			}
			before, err := readCurrentGeneration(ctx, storage.NewLayout(s.state.root), DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			s.state.cache = nil
			clear(counts)
			if _, err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{2, 3}}); err != nil {
				t.Fatal(err)
			}
			if counts[checkpointReadCanonical] != 2 || counts[checkpointVerifyReusedSegment] != 2 || counts[checkpointWriteVectors] != 1 {
				t.Fatal(counts)
			}
			after, err := readCurrentGeneration(ctx, storage.NewLayout(s.state.root), DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			refs := after.manifest.Segments
			if len(refs) != 3 || refs[0] != before.manifest.Segments[0] || refs[2] != before.manifest.Segments[3] {
				t.Fatal("unselected objects changed")
			}
			if err := idx.ReplaceDocument(ctx, "b", []ChunkEmbedding{{
				Ref: Ref{ID: "new-b", DocID: "b", Field: document.DefaultField, EndByte: 1}, Embedding: values[4],
			}}); err != nil {
				t.Fatal(err)
			}
			if err := idx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			policy := CompactionPolicy{StaleRowThreshold: 1}
			if r, err := idx.Compact(ctx, CompactOptions{Policy: &policy}); err != nil || !r.Changed {
				t.Fatal(r, err)
			}
			if _, err := idx.Compact(ctx, CompactOptions{}); err != nil {
				t.Fatal(err)
			}
			snap := testSnapshot(t, ctx, idx)
			if len(snap.Segments) != 1 || len(snap.Segments[0].Rows) != 4 {
				t.Fatal("expected four live rows")
			}
			for n, id := range []VectorID{1, 3, 4, 5} {
				if snap.Segments[0].Rows[n].VectorID != id {
					t.Fatal(snap.Segments[0].Rows)
				}
			}
			spec, _ := vector.NewSpec(2)
			exact, err := vector.NewFloat32Matrix(spec, [][]float32{values[0], values[2], values[3], values[4]})
			if err != nil {
				t.Fatal(err)
			}
			want, err := encodeVectors(ctx, DefaultLimits(), io.Discard, exact)
			if err != nil {
				t.Fatal(err)
			}
			floatStore, err := Open(ctx, s.state.root, OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			matrix := testSnapshot(t, ctx, floatStore.Index()).Segments[0].Index.Vectors().(*vector.Float32Matrix)
			got, err := encodeVectors(ctx, DefaultLimits(), io.Discard, matrix)
			if err != nil || got != want {
				t.Fatal("canonical row bits changed", err)
			}
			reopened := reopenTestStore(t, s)
			query := [][]float32{values[1]}
			original, err := idx.Search(ctx, query, 4, QueryConfig{})
			if err != nil {
				t.Fatal(err)
			}
			actual, err := reopened.Index().Search(ctx, query, 4, QueryConfig{})
			if err != nil || !reflect.DeepEqual(original.Hits, actual.Hits) {
				t.Fatal(original, actual, err)
			}
		})
	}
}

func TestStoreRequiresIntactCanonicalSource(t *testing.T) {
	for _, repr := range []vector.Representation{vector.Float32, vector.Int8} {
		t.Run(fmt.Sprint(repr), func(t *testing.T) {
			ctx := t.Context()
			cfg := newStoreTestIndex(t).Config()
			cfg.Representation = repr
			cfg.Operational.Capacity.MaxSegments = 1
			s, err := Create(ctx, t.TempDir(), cfg, CreateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			g := storeAdd(t, s, "one")
			idx := s.Index()
			view := idx.currentView()
			if err := stageTestDocument(ctx, idx, "two", []float32{0, 1}); err != nil {
				t.Fatal(err)
			}
			path := findStoredFile(t, s.state.root, storage.VectorsFileName)
			original, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			check := func(ctx context.Context, want error) {
				t.Helper()
				if err := idx.Commit(ctx); !errors.Is(err, want) {
					t.Fatalf("commit: %v, want %v", err, want)
				}
				if idx.currentView() != view || s.Status() != (StoreStatus{State: StoreReady, Generation: g}) {
					t.Fatal(s.Status())
				}
				if _, err := capture(t.Context(), idx); !errors.Is(err, ErrPendingMutations) {
					t.Fatal(err)
				}
				if info, err := Inspect(t.Context(), s.state.root, Limits{}); err != nil || info.Generation != g {
					t.Fatal(info, err)
				}
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			check(ctx, ErrCorrupt)
			corrupt := bytes.Clone(original)
			corrupt[len(corrupt)-1] ^= 1
			if err := os.WriteFile(path, corrupt, 0600); err != nil {
				t.Fatal(err)
			}
			check(ctx, ErrCorrupt)
			// A valid SVEC with the same shape and CRC of its own must
			// still match the exact hash recorded in the bound manifest.
			spec, _ := vector.NewSpec(2)
			other, err := vector.NewFloat32Matrix(spec, [][]float32{{-1, 0}})
			if err != nil {
				t.Fatal(err)
			}
			var encoded bytes.Buffer
			if _, err := encodeVectors(ctx, DefaultLimits(), &encoded, other); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, encoded.Bytes(), 0600); err != nil {
				t.Fatal(err)
			}
			check(ctx, ErrCorrupt)
			if err := os.WriteFile(path, original, 0600); err != nil {
				t.Fatal(err)
			}
			cancelCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			s.state.cfg.checkpoints.beforeStep = func(step checkpoint) error {
				if step == checkpointReadCanonical {
					cancel()
				}
				return nil
			}
			check(cancelCtx, context.Canceled)
			s.state.cfg.checkpoints = checkpoints{}
			if err := idx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if reopenTestStore(t, s).Index().Statistics().LiveVectors != 2 {
				t.Fatal("retry lost rows")
			}
		})
	}
}

func TestOpenQuantizesStoredSegment(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	src := newStoreTestIndex(t)
	addTestDocumentSegment(t, ctx, src, "near", []float32{1, 0.3})
	addTestDocumentSegment(t, ctx, src, "far", []float32{-1, 0})
	saveTestGenerations(t, ctx, root, src, 1)

	loaded, err := Open(ctx, root, OpenOptions{Representation: vector.Int8})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := testSnapshot(t, ctx, loaded.Index())
	if snapshot.Revision.Config.Representation != vector.Int8 || len(snapshot.Segments) != 2 {
		t.Fatal("expected two Int8 segments")
	}
	for _, seg := range snapshot.Segments {
		if _, ok := seg.Index.Vectors().(*vector.Int8Matrix); !ok {
			t.Fatalf("loaded %T", seg.Index.Vectors())
		}
	}
	result, err := loaded.Index().Search(ctx, [][]float32{{1, 0}}, 2, QueryConfig{})
	if err != nil || len(result.Hits) != 2 || result.Hits[0].BestChunk.DocID != "near" {
		t.Fatalf("loaded search: %+v, %v", result, err)
	}
	info, err := Inspect(ctx, root, Limits{})
	if err != nil || info.IndexConfig.Representation != vector.Float32 {
		t.Fatalf("stored representation: %v, %v", info.IndexConfig.Representation, err)
	}
}

func TestStorePreservesFloat32AcrossCapacityCompaction(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	cfg := newStoreTestIndex(t).Config()
	cfg.Representation = vector.Int8
	cfg.Operational.Capacity.MaxSegments = 1 // second commit merges disk and pending rows
	store, err := Create(ctx, root, cfg, CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	spec, _ := vector.NewSpec(cfg.Dimensions)
	input := [][]float32{{1, 0.317}, {-4, 1.137}}
	for i, id := range []document.ID{"first", "second"} {
		idx := store.Index()
		if err := stageTestDocument(ctx, idx, id, input[i]); err != nil {
			t.Fatal(err)
		}
		if err := idx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		ram := testSnapshot(t, ctx, idx)
		if len(ram.Segments) != 1 {
			t.Fatal("expected one segment after commit")
		}
		if _, ok := ram.Segments[0].Index.Vectors().(*vector.Int8Matrix); !ok {
			t.Fatal("expected Int8 search matrix")
		}
		stored, err := Open(ctx, root, OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		rows := testSnapshot(t, ctx, stored.Index()).Segments[0].Index.Vectors().(*vector.Float32Matrix)
		got, err := encodeVectors(ctx, DefaultLimits(), io.Discard, rows)
		if err != nil {
			t.Fatal(err)
		}
		exact, err := vector.NewFloat32Matrix(spec, input[:i+1])
		if err != nil {
			t.Fatal(err)
		}
		want, err := encodeVectors(ctx, DefaultLimits(), io.Discard, exact)
		if err != nil || got != want {
			t.Fatalf("generation %d: SVEC differs from exact Float32 rows: %v", store.Status().Generation.ID, err)
		}
		store = reopenTestStore(t, store)
	}
}

func TestInt8SemanticCommitRetryAndCompaction(t *testing.T) {
	ctx := t.Context()
	cfg := newStoreTestIndex(t).Config()
	cfg.Representation = vector.Int8
	root := t.TempDir()
	store, err := Create(ctx, root, cfg, CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	idx := store.Index()
	a, b := []float32{1, 2.7}, []float32{-2, 1.3}
	add := func(id document.ID, row []float32) {
		t.Helper()
		if err := idx.AddDocument(ctx, id, []ChunkEmbedding{{Ref: Ref{ID: "chunk", DocID: id, Field: "body", EndByte: 1}, Embedding: row}}); err != nil {
			t.Fatal(err)
		}
		if err := idx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	add("first", a)
	old := idx.currentView()
	if err := idx.AddDocument(ctx, "second", []ChunkEmbedding{{
		Ref: Ref{ID: "second-chunk", DocID: "second", Field: "body", EndByte: 1}, Embedding: b,
	}}); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	before := store.Status()
	store.state.cfg.checkpoints.afterStep = func(step checkpoint) error {
		if step == checkpointWriteVectors {
			cancel()
		}
		return cancelCtx.Err()
	}
	err = idx.Commit(cancelCtx)
	store.state.cfg.checkpoints = checkpoints{}
	if !errors.Is(err, context.Canceled) || idx.currentView() != old {
		t.Fatalf("canceled commit: %v", err)
	}
	layout := storage.NewLayout(root)
	files, err := os.ReadDir(layout.Segments)
	if err != nil || len(files) != 1 || reopenTestStore(t, store).Status() != before {
		t.Fatalf("files after cancellation: %v, %v", files, err)
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	add("deleted", []float32{0, 1})
	if err := idx.DeleteDocument(ctx, "deleted"); err != nil {
		t.Fatal(err)
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Compact(ctx, CompactOptions{}); err != nil {
		t.Fatal(err)
	}
	snap := testSnapshot(t, ctx, idx)
	if len(snap.Segments) != 1 {
		t.Fatal("expected one compacted segment")
	}
	if _, ok := snap.Segments[0].Index.Vectors().(*vector.Int8Matrix); !ok {
		t.Fatal("compaction changed search representation")
	}
	// Match the exact Float32 writer byte for byte, including header and CRC.
	spec, _ := vector.NewSpec(2)
	exact, err := vector.NewFloat32Matrix(spec, [][]float32{a, b})
	if err != nil {
		t.Fatal(err)
	}
	var expected bytes.Buffer
	if _, err := vector.Write(ctx, &expected, exact, vector.FileLimits{MaxVectors: 2, MaxDimensions: 2, MaxVectorBytes: 16}); err != nil {
		t.Fatal(err)
	}
	current, err := readCurrentGeneration(ctx, layout, DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if len(current.manifest.Segments) != 1 {
		t.Fatal("expected one persisted segment")
	}
	dir := layout.Segment(current.manifest.Segments[0].SegmentDirName)
	data, err := os.ReadFile(filepath.Join(dir, storage.VectorsFileName))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, expected.Bytes()) {
		t.Fatal("compacted SVEC differs from exact Float32 rows")
	}
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		view  *IndexView
		count int
	}{{old, 1}, {idx.View(), 2}} {
		result, err := tc.view.Search(ctx, [][]float32{a}, 2, QueryConfig{})
		if err != nil || len(result.Hits) != tc.count || result.Hits[0].BestChunk.DocID != "first" {
			t.Fatalf("RAM search without storage: %v, %v", result.Hits, err)
		}
	}
	// Restoring the physical graph and compacting a new view are also pure
	// index operations, even after every exact SVEC has been removed.
	restored, err := restore(ctx, snap)
	if err != nil {
		t.Fatal(err)
	}
	addTestDocumentSegment(t, ctx, restored, "third", []float32{0, 1})
	if _, err := restored.Compact(ctx, CompactOptions{}); err != nil {
		t.Fatal(err)
	}
	result, err := restored.Search(ctx, [][]float32{{0, 1}}, 1, QueryConfig{})
	if err != nil || len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "third" {
		t.Fatalf("restored RAM index: hits=%v, err=%v", result.Hits, err)
	}
}

func TestSemanticInt8PrototypeFixture(t *testing.T) {
	ctx := t.Context()
	cfg := newStoreTestIndex(t).Config()
	cfg.Representation = vector.Int8
	cfg.Dimensions = 768
	cfg.Operational.Capacity.MaxLiveVectors = 32
	cfg.Build = hnsw.BuildConfig{MaxNeighbors: 4, EfConstruction: 16, Seed: 7}
	idx, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var query []float32
	for i := range 32 {
		row := make([]float32, cfg.Dimensions)
		for j := range row {
			row[j] = float32(((i+3)*(j+7))%131 - 65)
		}
		if i == 11 {
			query = row
		}
		id := document.ID(fmt.Sprintf("doc-%02d", i))
		if err := idx.AddDocument(ctx, id, []ChunkEmbedding{{Ref: Ref{ID: "chunk", DocID: id, Field: "body", EndByte: 1}, Embedding: row}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	graph := testSnapshot(t, ctx, idx).Segments[0].Index
	// Generated independently with compact.go convert("per-invNorm-x4"),
	// the compact research overlay, and the same fixed vector FileRef.
	meta, err := graph.WriteGraph(ctx, io.Discard, hnsw.FileRef{Size: 1, SHA256: sha256.Sum256([]byte("compact-build"))})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprintf("%x", meta.SHA256); got != "fcb850e8a18b0ad282dc49099ff77de96d826a5431ac817de9393a3d681d9527" {
		t.Fatalf("graph digest %s", got)
	}
	res, err := graph.Search(ctx, query, 5, hnsw.QueryConfig{EfSearch: 16, VisitLimit: 32})
	if err != nil || len(res.Hits) != 5 {
		t.Fatalf("hits %v: %v", res.Hits, err)
	}
	for i, want := range []struct {
		ordinal vector.Ordinal
		bits    uint64
	}{
		{11, 0x3e7f189cc1000000}, {25, 0x3fe005aa0dd20045}, {4, 0x3fe0083991af4b4c}, {26, 0x3fea713274251344}, {18, 0x3feaf11347084417},
	} {
		if hit := res.Hits[i]; hit.Ordinal != want.ordinal || math.Float64bits(hit.Distance) != want.bits {
			t.Fatalf("hit %d: %+v", i, hit)
		}
	}
}

func encodeVectors(ctx context.Context, limits Limits, w io.Writer, rows *vector.Float32Matrix) (vector.FileRef, error) {
	meta, err := vector.Write(ctx, w, rows, limits.vectorFileLimits())
	return meta.FileRef, err
}

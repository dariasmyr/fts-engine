package persistence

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
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestLoadQuantizesStoredSegment(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	src := newTestIndex(t)
	addTestDocumentSegment(t, ctx, src, "near", []float32{1, 0.3})
	addTestDocumentSegment(t, ctx, src, "far", []float32{-1, 0})
	saveTestGenerations(t, ctx, root, src, 1)

	loaded, err := Load(ctx, root, LoadOptions{Representation: vector.Int8})
	if err != nil {
		t.Fatal(err)
	}
	snapshot := testSnapshot(t, ctx, loaded.Index)
	if snapshot.Revision.Config.Representation != vector.Int8 || len(snapshot.Segments) != 2 {
		t.Fatal("expected two Int8 segments")
	}
	for _, seg := range snapshot.Segments {
		if _, ok := seg.Index.Vectors().(*vector.Int8Matrix); !ok {
			t.Fatalf("loaded %T", seg.Index.Vectors())
		}
	}
	result, err := loaded.Index.Search(ctx, [][]float32{{1, 0}}, 2, index.QueryConfig{})
	if err != nil || len(result.Hits) != 2 || result.Hits[0].DocID != "near" {
		t.Fatalf("loaded search: %+v, %v", result, err)
	}
	info, err := ReadCurrentMetadata(ctx, root, Limits{})
	if err != nil || info.IndexConfig.Representation != vector.Float32 {
		t.Fatalf("stored representation: %v, %v", info.IndexConfig.Representation, err)
	}
}

func TestCommitAndSaveInt8PreservesFloat32AcrossResume(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	cfg := newTestIndex(t).Config()
	cfg.Representation = vector.Int8
	cfg.Operational.Capacity.MaxSegments = 1 // second commit merges disk and pending rows
	idx, err := index.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	spec, _ := vector.NewSpec(cfg.Dimensions)
	input := [][]float32{{1, 0.317}, {-4, 1.137}}
	var gen Generation
	for i, id := range []document.ID{"first", "second"} {
		if err := stageTestDocument(ctx, idx, id, input[i]); err != nil {
			t.Fatal(err)
		}
		gen, err = CommitAndSave(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &gen})
		if err != nil {
			t.Fatal(err)
		}
		ram := testSnapshot(t, ctx, idx)
		if len(ram.Segments) != 1 {
			t.Fatal("expected one segment after commit")
		}
		if _, ok := ram.Segments[0].Index.Vectors().(*vector.Int8Matrix); !ok {
			t.Fatal("expected Int8 search matrix")
		}
		stored, err := Load(ctx, root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		rows := testSnapshot(t, ctx, stored.Index).Segments[0].Index.Vectors().(*vector.Float32Matrix)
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
			t.Fatalf("generation %d: SVEC differs from exact Float32 rows: %v", gen.ID, err)
		}
		resumed, err := Load(ctx, root, LoadOptions{Representation: vector.Int8})
		if err != nil {
			t.Fatal(err)
		}
		idx = resumed.Index
	}
}

func TestInt8SemanticCommitRetryAndCompaction(t *testing.T) {
	ctx := t.Context()
	cfg := newTestIndex(t).Config()
	cfg.Representation = vector.Int8
	w, err := NewInt8Workspace(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Error(err)
		}
	})
	idx, err := index.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	a, b := []float32{1, 2.7}, []float32{-2, 1.3}
	add := func(id document.ID, row []float32) {
		t.Helper()
		if err := idx.AddDocument(ctx, id, []index.ChunkEmbedding{{Ref: index.Ref{ID: "chunk", DocID: id, Field: "body", EndByte: 1}, Embedding: row}}); err != nil {
			t.Fatal(err)
		}
		if err := w.Commit(ctx, idx, nil); err != nil {
			t.Fatal(err)
		}
	}
	add("first", a)
	old := idx.View()
	if err := idx.AddDocument(ctx, "second", []index.ChunkEmbedding{{
		Ref: index.Ref{ID: "second-chunk", DocID: "second", Field: "body", EndByte: 1}, Embedding: b,
	}}); err != nil {
		t.Fatal(err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	err = w.Commit(cancelCtx, idx, func(index.Snapshot) error { cancel(); return cancelCtx.Err() })
	if !errors.Is(err, context.Canceled) || idx.View() != old {
		t.Fatalf("canceled commit: %v", err)
	}
	files, err := os.ReadDir(w.dir)
	if err != nil || len(files) != 1 {
		t.Fatalf("files after cancellation: %v, %v", files, err)
	}
	if err := w.Commit(ctx, idx, nil); err != nil {
		t.Fatal(err)
	}
	add("deleted", []float32{0, 1})
	if err := idx.DeleteDocument(ctx, "deleted"); err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(ctx, idx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Compact(ctx, idx, index.CompactOptions{}); err != nil {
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
	files, err = os.ReadDir(w.dir)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, f := range files {
		data, err := os.ReadFile(filepath.Join(w.dir, f.Name()))
		if err != nil {
			t.Fatal(err)
		}
		found = found || bytes.Equal(data, expected.Bytes())
	}
	if !found {
		t.Fatal("compacted SVEC differs from exact Float32 rows")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		view  *index.IndexView
		count int
	}{{old, 1}, {idx.View(), 2}} {
		result, err := tc.view.Search(ctx, [][]float32{a}, 2, index.QueryConfig{})
		if err != nil || len(result.Hits) != tc.count || result.Hits[0].DocID != "first" {
			t.Fatalf("RAM search after Close: %v, %v", result.Hits, err)
		}
	}
	// Restoring the physical graph and compacting a new view are also pure
	// index operations, even after every exact SVEC has been removed.
	restored, err := index.Restore(ctx, snap)
	if err != nil {
		t.Fatal(err)
	}
	addTestDocumentSegment(t, ctx, restored, "third", []float32{0, 1})
	if _, err := restored.Compact(ctx, index.CompactOptions{}); err != nil {
		t.Fatal(err)
	}
	result, err := restored.Search(ctx, [][]float32{{0, 1}}, 1, index.QueryConfig{})
	if err != nil || len(result.Hits) != 1 || result.Hits[0].DocID != "third" {
		t.Fatalf("restored RAM index: hits=%v, err=%v", result.Hits, err)
	}
}

func TestSemanticInt8PrototypeFixture(t *testing.T) {
	ctx := t.Context()
	cfg := newTestIndex(t).Config()
	cfg.Representation = vector.Int8
	cfg.Dimensions = 768
	cfg.Operational.Capacity.MaxLiveVectors = 32
	cfg.Build = hnsw.BuildConfig{MaxNeighbors: 4, EfConstruction: 16, Seed: 7}
	idx, err := index.New(cfg)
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
		if err := idx.AddDocument(ctx, id, []index.ChunkEmbedding{{Ref: index.Ref{ID: "chunk", DocID: id, Field: "body", EndByte: 1}, Embedding: row}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Commit(ctx, nil); err != nil {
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

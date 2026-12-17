package persistence_test

import (
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestRound4SaveDoesNotSilentlyReuseDifferentPhysicalSegment(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	client := persistentTestClient(t, "v1")
	config := persistentTestConfig(t, client).Index
	config.Build = hnsw.BuildConfig{MaxNeighbors: 4, EfConstruction: 16, Seed: 17}
	idx, err := index.New(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.AddDocument(ctx, "alpha", round4Embedding("alpha", []float32{1, 0})); err != nil {
		t.Fatal(err)
	}
	first, err := semanticpersist.CommitAndSave(ctx, root, idx, semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &semanticpersist.Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := idx.Snapshot(ctx)
	if err != nil || len(metadata.Segments) != 1 {
		t.Fatalf("Snapshot: segments = %d, error = %v", len(metadata.Segments), err)
	}
	wantRow := []float32{-1, 0}
	spec, err := vector.NewSpec(config.Dimensions)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := vector.NewFloat32Matrix(spec, [][]float32{wantRow})
	if err != nil {
		t.Fatal(err)
	}
	metadata.Segments[0].Index, err = hnsw.Build(ctx, replacement, hnsw.Config{
		Build: metadata.Revision.Config.Build, Search: metadata.Revision.Config.Operational.SearchDefaults,
	})
	if err != nil {
		t.Fatal(err)
	}
	restored, err := index.Restore(ctx, metadata)
	if err != nil {
		t.Fatal(err)
	}
	query := [][]float32{wantRow}
	wantSearch, err := restored.Search(ctx, query, 1, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	next, err := semanticpersist.Save(ctx, root, restored, semanticpersist.SaveOptions{ExpectedCurrentGeneration: &first})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Generation.ID != next.ID || next.ID == first.ID {
		t.Fatalf("save returned generation %d, loaded %d, original %d", next.ID, loaded.Generation.ID, first.ID)
	}
	reloaded, err := loaded.Index.Snapshot(ctx)
	if err != nil || len(reloaded.Segments) != 1 {
		t.Fatalf("loaded Snapshot: segments = %d, error = %v", len(reloaded.Segments), err)
	}
	gotRow := make([]float32, len(wantRow))
	if err := reloaded.Segments[0].Index.Vectors().(*vector.Float32Matrix).ReadInto(ctx, 0, gotRow); err != nil {
		t.Fatal(err)
	}
	gotSearch, err := loaded.Index.Search(ctx, query, 1, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotRow, wantRow) || !reflect.DeepEqual(gotSearch, wantSearch) {
		t.Fatalf("generation %d silently reused old data: row %v, want %v; search %+v, want %+v", next.ID, gotRow, wantRow, gotSearch, wantSearch)
	}
}

func round4Embedding(id document.ID, values []float32) []index.ChunkEmbedding {
	return []index.ChunkEmbedding{{Ref: index.Ref{
		ID: index.ChunkID(id + "-chunk"), DocID: id, Field: document.DefaultField, EndByte: 1,
	}, Embedding: values}}
}

package index

import (
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestDetachedRestoreCannotReplaceStoreSegment(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	config := Config{
		Dimensions: 2,
		Build:      hnsw.BuildConfig{MaxNeighbors: 4, EfConstruction: 16, Seed: 17},
		Operational: OperationalLimits{
			Capacity:  CapacityLimits{MaxLiveVectors: 16},
			Ingestion: IngestionLimits{MaxChunksPerDocument: 2},
			Search:    SearchLimits{MaxResults: 4, MaxCandidateChunks: 16, MaxChunksPerResult: 2},
		},
	}
	store, err := Create(ctx, root, config, CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	idx := store.Index()
	if err := idx.AddDocument(ctx, "alpha", isolationEmbedding("alpha", []float32{1, 0})); err != nil {
		t.Fatal(err)
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	first := store.Status().Generation
	metadata, err := capture(ctx, idx)
	if err != nil || len(metadata.Segments) != 1 {
		t.Fatalf("indexSnapshot: segments = %d, error = %v", len(metadata.Segments), err)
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
	restored, err := restore(ctx, metadata)
	if err != nil {
		t.Fatal(err)
	}
	query := [][]float32{wantRow}
	wantSearch, err := restored.Search(ctx, query, 1, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if restored.HasPersistence() {
		t.Fatal("restore inherited storage")
	}
	loaded, err := Open(ctx, root, OpenOptions{})
	if err != nil || loaded.Status().Generation != first {
		t.Fatal(err)
	}
	reloaded, err := capture(ctx, loaded.Index())
	if err != nil || len(reloaded.Segments) != 1 {
		t.Fatalf("loaded indexSnapshot: segments = %d, error = %v", len(reloaded.Segments), err)
	}
	gotRow := make([]float32, len(wantRow))
	if err := reloaded.Segments[0].Index.Vectors().(*vector.Float32Matrix).ReadInto(ctx, 0, gotRow); err != nil {
		t.Fatal(err)
	}
	gotSearch, err := loaded.Index().Search(ctx, query, 1, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotRow, []float32{1, 0}) || reflect.DeepEqual(gotSearch, wantSearch) {
		t.Fatalf("detached snapshot affected stored data: %v, %v", gotRow, gotSearch)
	}
}

func isolationEmbedding(id document.ID, values []float32) []ChunkEmbedding {
	return []ChunkEmbedding{{Ref: Ref{
		ID: ChunkID(id + "-chunk"), DocID: id, Field: document.DefaultField, EndByte: 1,
	}, Embedding: values}}
}

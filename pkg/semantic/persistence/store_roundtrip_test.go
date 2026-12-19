package persistence_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
)

func TestOpenRejectsRepresentationBeforeOpeningRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	loaded, err := semanticpersist.Open(t.Context(), root, semanticpersist.OpenOptions{Representation: 255})
	if !errors.Is(err, os.ErrInvalid) || loaded != nil {
		t.Errorf("Open with unknown representation = (%v, %v), want empty result and %v", loaded, err, os.ErrInvalid)
	}
}

func TestStoreOpenRestoresHNSWSearch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	config := index.Config{
		Dimensions: 2,

		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 16},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 2},
			Search:    index.SearchLimits{MaxResults: 4, MaxCandidateChunks: 16, MaxChunksPerResult: 2},
		},
	}
	root := t.TempDir()
	store, err := semanticpersist.Create(ctx, root, config, semanticpersist.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	idx := store.Index()
	for _, item := range []struct {
		docID  document.ID
		vector []float32
	}{
		{docID: "near", vector: []float32{0, 1}},
		{docID: "far", vector: []float32{10, 1}},
	} {
		err := idx.AddDocument(ctx, item.docID, []index.ChunkEmbedding{{
			Ref: index.Ref{
				ID:      index.ChunkID(item.docID + "-chunk"),
				DocID:   item.docID,
				Field:   document.DefaultField,
				EndByte: 1,
			},
			Embedding: item.vector,
		}})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	query := [][]float32{{0.1, 1}}
	want, err := idx.Search(ctx, query, 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	generation := store.Status().Generation
	if generation.ID != 2 {
		t.Fatalf("generation ID = %d, want 2", generation.ID)
	}

	loadedResult, err := semanticpersist.Open(ctx, root, semanticpersist.OpenOptions{Limits: semanticpersist.DefaultLimits()})
	if err != nil {
		t.Fatal(err)
	}
	loaded, loadedGeneration := loadedResult.Index(), loadedResult.Status().Generation
	if loadedGeneration != generation {
		t.Fatalf("Open() generation = %v, want %v", loadedGeneration, generation)
	}
	got, err := loaded.Search(ctx, query, 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search result = %+v, want %+v", got, want)
	}
	if err := loaded.Commit(ctx); err != nil || loadedResult.Status().Generation != loadedGeneration {
		t.Fatalf("no-op changed generation: %v", err)
	}
}

func TestStoreReopenAfterCompactionContinuesWriting(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	config := index.Config{
		Dimensions: 2,

		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 16, MaxStaleVectors: 16, MaxSegments: 8},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 2},
			Search: index.SearchLimits{
				MaxResults:         4,
				MaxCandidateChunks: 16,
				MaxChunksPerResult: 2,
			},
		},
	}
	root := t.TempDir()
	store, err := semanticpersist.Create(ctx, root, config, semanticpersist.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	idx := store.Index()
	add := func(docID document.ID, values []float32) {
		t.Helper()
		err := idx.AddDocument(ctx, docID, []index.ChunkEmbedding{{
			Ref: index.Ref{
				ID:      index.ChunkID(docID + "-chunk"),
				DocID:   docID,
				Field:   document.DefaultField,
				EndByte: 1,
			},
			Embedding: values,
		}})
		if err != nil {
			t.Fatal(err)
		}
	}

	add("replace", []float32{0, 1})
	add("delete", []float32{10, 1})
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := idx.ReplaceDocument(ctx, "replace", []index.ChunkEmbedding{{
		Ref: index.Ref{
			ID: "replace-new", DocID: "replace", Field: document.DefaultField, EndByte: 1,
		},
		Embedding: []float32{20, 1},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := idx.DeleteDocument(ctx, "delete"); err != nil {
		t.Fatal(err)
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Compact(ctx, index.CompactOptions{}); err != nil {
		t.Fatal(err)
	}

	generation := store.Status().Generation
	loadedResult, err := semanticpersist.Open(ctx, root, semanticpersist.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	loaded, loadedGeneration := loadedResult.Index(), loadedResult.Status().Generation
	if loadedGeneration != generation {
		t.Fatalf("Open() generation = %v, want %v", loadedGeneration, generation)
	}
	if got := loaded.Statistics(); got.Documents != 1 || got.PhysicalVectors != 1 ||
		got.LiveVectors != 1 || got.StaleVectors != 0 || got.MaxAllocatedVectorID != 3 {
		t.Fatalf("loaded compacted statistics = %+v", got)
	}
	result, err := loaded.Search(ctx, [][]float32{{20, 1}}, 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "replace" {
		t.Fatalf("loaded compacted hits = %+v, want replace", result.Hits)
	}

	idx = loaded
	add("continued", []float32{30, 1})
	err = loaded.Commit(ctx)
	nextGeneration := loadedResult.Status().Generation
	reopenedResult, err := semanticpersist.Open(ctx, root, semanticpersist.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	reopened, reopenedGeneration := reopenedResult.Index(), reopenedResult.Status().Generation
	if reopenedGeneration != nextGeneration {
		t.Fatalf("reopened generation = %v, want %v", reopenedGeneration, nextGeneration)
	}
	if got := reopened.Statistics(); got.Documents != 2 || got.LiveVectors != 2 || got.MaxAllocatedVectorID != 4 {
		t.Fatalf("continued statistics = %+v", got)
	}
	result, err = reopened.Search(ctx, [][]float32{{30, 1}}, 1, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "continued" {
		t.Fatalf("continued hits = %+v, want continued", result.Hits)
	}
}

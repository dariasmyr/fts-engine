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
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestLoadRejectsVectorAccessBeforeOpeningRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	for _, tc := range []struct {
		access semanticpersist.VectorAccess
		want   error
	}{
		{semanticpersist.VectorAccessMmap, errors.ErrUnsupported},
		{255, os.ErrInvalid},
	} {
		loaded, err := semanticpersist.Load(t.Context(), root, semanticpersist.LoadOptions{VectorAccess: tc.access})
		if !errors.Is(err, tc.want) || loaded != (semanticpersist.Loaded{}) {
			t.Errorf("Load(mode=%d) = (%v, %v), want empty result and %v", tc.access, loaded, err, tc.want)
		}
	}
}

func TestSaveLoadRestoresHNSWSearch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	config := index.Config{
		Dimensions: 2,
		Metric:     vector.MetricL2Squared,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 16},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 2},
			Search:    index.SearchLimits{MaxResults: 4, MaxCandidateChunks: 16, MaxChunksPerResult: 2},
		},
	}
	idx, err := index.New(config)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		docID  document.ID
		vector []float32
	}{
		{docID: "near", vector: []float32{0, 0}},
		{docID: "far", vector: []float32{10, 0}},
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
	if err := idx.Commit(ctx, nil); err != nil {
		t.Fatal(err)
	}

	query := [][]float32{{0.1, 0}}
	want, err := idx.Search(ctx, query, 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	generation, err := semanticpersist.Save(ctx, root, idx, semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &semanticpersist.Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if generation.ID != 1 {
		t.Fatalf("generation ID = %d, want 1", generation.ID)
	}

	loadedResult, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{Limits: semanticpersist.DefaultLimits()})
	loaded, loadedGeneration := loadedResult.Index, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	got, err := loaded.Search(ctx, query, 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("restored search result = %+v, want %+v", got, want)
	}
	next, err := semanticpersist.Save(ctx, root, loaded, semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &loadedGeneration,
	})
	if err != nil {
		t.Fatal(err)
	}
	if next.ID != 2 {
		t.Fatalf("Save() generation = %d, want 2", next.ID)
	}
}

func TestCompactSaveLoadContinuesWriting(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	config := index.Config{
		Dimensions: 2,
		Metric:     vector.MetricL2Squared,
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
	idx, err := index.New(config)
	if err != nil {
		t.Fatal(err)
	}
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

	add("replace", []float32{0, 0})
	add("delete", []float32{10, 0})
	if err := idx.Commit(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := idx.ReplaceDocument(ctx, "replace", []index.ChunkEmbedding{{
		Ref: index.Ref{
			ID: "replace-new", DocID: "replace", Field: document.DefaultField, EndByte: 1,
		},
		Embedding: []float32{20, 0},
	}}); err != nil {
		t.Fatal(err)
	}
	if err := idx.DeleteDocument(ctx, "delete"); err != nil {
		t.Fatal(err)
	}
	if err := idx.Commit(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Compact(ctx, index.CompactOptions{}); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	generation, err := semanticpersist.Save(ctx, root, idx, semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &semanticpersist.Generation{},
	})
	if err != nil {
		t.Fatal(err)
	}
	loadedResult, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{})
	loaded, loadedGeneration := loadedResult.Index, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if loadedGeneration.ID != generation.ID {
		t.Fatalf("Load() generation = %v, want %v", loadedGeneration, generation)
	}
	if got := loaded.Statistics(); got.Documents != 1 || got.PhysicalVectors != 1 ||
		got.LiveVectors != 1 || got.StaleVectors != 0 || got.MaxAllocatedVectorID != 3 {
		t.Fatalf("loaded compacted statistics = %+v", got)
	}
	result, err := loaded.Search(ctx, [][]float32{{20, 0}}, 2, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "replace" {
		t.Fatalf("loaded compacted hits = %+v, want replace", result.Hits)
	}

	idx = loaded
	add("continued", []float32{30, 0})
	nextGeneration, err := semanticpersist.CommitAndSave(ctx, root, loaded, semanticpersist.SaveOptions{
		ExpectedCurrentGeneration: &loadedGeneration,
	})
	if err != nil {
		t.Fatal(err)
	}
	reopenedResult, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{})
	reopened, reopenedGeneration := reopenedResult.Index, reopenedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	if reopenedGeneration.ID != nextGeneration.ID {
		t.Fatalf("reopened generation = %v, want %v", reopenedGeneration, nextGeneration)
	}
	if got := reopened.Statistics(); got.Documents != 2 || got.LiveVectors != 2 || got.MaxAllocatedVectorID != 4 {
		t.Fatalf("continued statistics = %+v", got)
	}
	result, err = reopened.Search(ctx, [][]float32{{30, 0}}, 1, index.QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "continued" {
		t.Fatalf("continued hits = %+v, want continued", result.Hits)
	}
}

package index

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestOpenEnforcesResourceLimitsAcrossRepresentations(t *testing.T) {
	s := createTestStore(t)
	for _, id := range []document.ID{"a", "b", "c", "d"} {
		addTestDocument(t, s.Index(), id, testChunk(id, "1", 1, 0))
	}
	mustCommit(t, s.Index())
	root := s.state.root
	current, err := readCurrentGeneration(t.Context(), storage.NewLayout(root), DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	largest := max(current.manifestRef.Size, current.manifest.MetadataRef.Size)
	for _, segment := range current.manifest.Segments {
		largest = max(largest, segment.VectorsFile.Size, segment.GraphFile.Size)
	}
	for _, tc := range []struct {
		name   string
		limits Limits
		detail string
	}{
		{"current", Limits{MaxFileBytes: 1}, "CURRENT"},
		{"file", Limits{MaxFileBytes: largest - 1}, "MaxFileBytes"},
		{"load", Limits{MaxFileBytes: largest, MaxLoadBytes: largest}, fmt.Sprintf("MaxLoadBytes=%d", largest)},
		{"vectors", Limits{MaxVectorBytes: 1}, "32 bytes exceeds MaxVectorBytes=1"},
		{"graph", Limits{MaxGraphBytes: 1}, "MaxGraphBytes=1"},
		{"links", Limits{MaxGraphLinks: 1}, "MaxLinks=1"},
		{"rows", Limits{MaxVectors: 3}, "row count 4 exceeds MaxVectors=3"},
		{"capacity", Limits{MaxVectors: 4}, "MaxLiveVectors=16 exceeds MaxVectors=4"},
		{"documents", Limits{MaxDocuments: 3}, "at least 4 distinct documents exceed MaxDocuments=3"},
		{"strings", Limits{MaxStringBytes: 1}, "MaxStringBytes=1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.limits.Validate(); err != nil {
				t.Fatal(err)
			}
			for _, repr := range []vector.Representation{vector.Float32, vector.Int8} {
				got, err := Open(t.Context(), root, OpenOptions{Limits: tc.limits, Representation: repr})
				if !errors.Is(err, ErrLimitExceeded) || errors.Is(err, ErrCorrupt) || got != (Store{}) {
					t.Fatalf("representation %d: store=%v, error=%v", repr, got, err)
				}
				if !strings.Contains(err.Error(), tc.detail) {
					t.Fatalf("representation %d: %v, want detail %q", repr, err, tc.detail)
				}
				if strings.Count(err.Error(), "limit exceeded") > 1 {
					t.Fatalf("repeated limit diagnosis: %v", err)
				}
			}
		})
	}
	if got := reopenTestStore(t, s); got.Status() != s.Status() {
		t.Fatal("failed Open changed CURRENT")
	}
}

func TestOpenRejectsRepresentationBeforeOpeningRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	loaded, err := Open(t.Context(), root, OpenOptions{Representation: 255})
	if !errors.Is(err, os.ErrInvalid) || loaded != (Store{}) {
		t.Errorf("Open with unknown representation = (%v, %v), want empty result and %v", loaded, err, os.ErrInvalid)
	}
}

func TestStoreOpenRestoresHNSWSearch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	config := Config{
		Dimensions: 2,

		Operational: OperationalLimits{
			Capacity:  CapacityLimits{MaxLiveVectors: 16},
			Ingestion: IngestionLimits{MaxChunksPerDocument: 2},
			Search:    SearchLimits{MaxResults: 4, MaxCandidateChunks: 16},
		},
	}
	root := t.TempDir()
	store, err := Create(ctx, root, config, CreateOptions{})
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
		err := idx.AddDocument(ctx, item.docID, []ChunkEmbedding{{
			Ref: Ref{
				ID:      ChunkID(item.docID + "-chunk"),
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
	want, err := idx.Search(ctx, query, 2, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	generation := store.Status().Generation
	if generation.ID != 2 {
		t.Fatalf("generation ID = %d, want 2", generation.ID)
	}

	loadedResult, err := Open(ctx, root, OpenOptions{Limits: DefaultLimits()})
	if err != nil {
		t.Fatal(err)
	}
	loaded, loadedGeneration := loadedResult.Index(), loadedResult.Status().Generation
	if loadedGeneration != generation {
		t.Fatalf("Open() generation = %v, want %v", loadedGeneration, generation)
	}
	got, err := loaded.Search(ctx, query, 2, QueryConfig{})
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
	config := Config{
		Dimensions: 2,

		Operational: OperationalLimits{
			Capacity:  CapacityLimits{MaxLiveVectors: 16, MaxStaleVectors: 16, MaxSegments: 8},
			Ingestion: IngestionLimits{MaxChunksPerDocument: 2},
			Search: SearchLimits{
				MaxResults:         4,
				MaxCandidateChunks: 16,
			},
		},
	}
	root := t.TempDir()
	store, err := Create(ctx, root, config, CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	idx := store.Index()
	add := func(docID document.ID, values []float32) {
		t.Helper()
		err := idx.AddDocument(ctx, docID, []ChunkEmbedding{{
			Ref: Ref{
				ID:      ChunkID(docID + "-chunk"),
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
	if err := idx.ReplaceDocument(ctx, "replace", []ChunkEmbedding{{
		Ref: Ref{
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
	if _, err := idx.Compact(ctx, CompactOptions{}); err != nil {
		t.Fatal(err)
	}

	generation := store.Status().Generation
	loadedResult, err := Open(ctx, root, OpenOptions{})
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
	result, err := loaded.Search(ctx, [][]float32{{20, 1}}, 2, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "replace" {
		t.Fatalf("loaded compacted hits = %+v, want replace", result.Hits)
	}

	idx = loaded
	add("continued", []float32{30, 1})
	err = loaded.Commit(ctx)
	nextGeneration := loadedResult.Status().Generation
	reopenedResult, err := Open(ctx, root, OpenOptions{})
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
	result, err = reopened.Search(ctx, [][]float32{{30, 1}}, 1, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "continued" {
		t.Fatalf("continued hits = %+v, want continued", result.Hits)
	}
}

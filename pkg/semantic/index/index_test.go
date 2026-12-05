package index

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestIndexOwnsMetricPreparation(t *testing.T) {
	index, err := New(Config{
		Dimensions: 2,
		Metric:     vector.MetricCosine,
		Operational: OperationalLimits{
			Capacity:  CapacityLimits{MaxLiveVectors: 8},
			Ingestion: IngestionLimits{MaxChunksPerDocument: 2},
			Search:    SearchLimits{MaxResults: 2, MaxCandidateChunks: 8, MaxChunksPerResult: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw := []float32{3, 4}
	if err := index.AddDocument(t.Context(), "doc", []ChunkEmbedding{{
		Ref:       Ref{ID: "chunk", DocID: "doc", Field: "body", EndByte: 1},
		Embedding: raw,
	}}); err != nil {
		t.Fatal(err)
	}
	raw[0] = 99
	if err := index.Commit(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	stored := make([]float32, 2)
	if err := index.View().segments[0].segment.index.Vectors().ReadInto(t.Context(), 0, stored); err != nil {
		t.Fatal(err)
	}
	if math.Abs(float64(stored[0])-0.6) > 1e-6 || math.Abs(float64(stored[1])-0.8) > 1e-6 {
		t.Fatalf("canonical embedding = %v, want [0.6 0.8]", stored)
	}
	result, err := index.Search(t.Context(), [][]float32{{6, 8}}, 1, QueryConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "doc" {
		t.Fatalf("Search() hits = %+v, want doc", result.Hits)
	}
}

func TestIndexRejectsMalformedUTF8MetadataWithoutMutation(t *testing.T) {
	invalidUTF8 := string([]byte{0xff})
	tests := []struct {
		name  string
		docID document.ID
		ref   Ref
		want  error
	}{
		{
			name: "document ID", docID: document.ID(invalidUTF8),
			ref:  Ref{ID: "chunk", DocID: document.ID(invalidUTF8), Field: "body", EndByte: 1},
			want: ErrInvalidDocID,
		},
		{
			name: "ref document ID", docID: "doc",
			ref:  Ref{ID: "chunk", DocID: document.ID(invalidUTF8), Field: "body", EndByte: 1},
			want: ErrInvalidBatch,
		},
		{
			name: "chunk ID", docID: "doc",
			ref:  Ref{ID: ChunkID(invalidUTF8), DocID: "doc", Field: "body", EndByte: 1},
			want: ErrInvalidBatch,
		},
		{
			name: "field", docID: "doc",
			ref:  Ref{ID: "chunk", DocID: "doc", Field: invalidUTF8, EndByte: 1},
			want: ErrInvalidBatch,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index := newTestIndex(t)
			before := index.Statistics()
			err := index.AddDocument(t.Context(), tt.docID, []ChunkEmbedding{{
				Ref: tt.ref, Embedding: []float32{1, 0},
			}})
			if !errors.Is(err, tt.want) || !errors.Is(err, ErrInvalidUTF8) {
				t.Fatalf("AddDocument() error = %v, want %v and ErrInvalidUTF8", err, tt.want)
			}
			if after := index.Statistics(); after != before {
				t.Fatalf("Statistics() changed from %+v to %+v", before, after)
			}
			if !index.pending.empty() {
				t.Fatal("invalid metadata changed pending state")
			}
		})
	}
}

func TestIndexDocumentLifecycleAndCompaction(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	addTestDocument(t, index, "doc-b", testChunk("doc-b", "b-1", 10, 0))
	mustCommit(t, index)
	assertStatistics(t, index.Statistics(), Statistics{
		Documents:            2,
		Segments:             1,
		PhysicalVectors:      2,
		LiveVectors:          2,
		MaxAllocatedVectorID: 2,
	})

	replaceTestDocument(t, index, "doc-a", testChunk("doc-a", "a-2", 20, 0))
	assertNearestDocument(t, index, []float32{0, 0}, "doc-a")
	assertNearestDocument(t, index, []float32{20, 0}, "doc-b")
	if _, err := index.Compact(ctx, CompactOptions{}); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("Compact() with pending replacement error = %v, want %v", err, ErrPendingMutations)
	}
	mustCommit(t, index)
	assertNearestDocument(t, index, []float32{20, 0}, "doc-a")
	assertStatistics(t, index.Statistics(), Statistics{
		Documents:            2,
		Segments:             2,
		PhysicalVectors:      3,
		LiveVectors:          2,
		StaleVectors:         1,
		MaxAllocatedVectorID: 3,
	})

	if err := index.DeleteDocument(ctx, "doc-b"); err != nil {
		t.Fatalf("Delete() error = %v", err)
	}
	assertNearestDocument(t, index, []float32{10, 0}, "doc-b")
	mustCommit(t, index)
	assertStatistics(t, index.Statistics(), Statistics{
		Documents:            1,
		Segments:             2,
		PhysicalVectors:      3,
		LiveVectors:          1,
		StaleVectors:         2,
		MaxAllocatedVectorID: 3,
	})
	assertNearestDocument(t, index, []float32{10, 0}, "doc-a")

	if _, err := index.Compact(ctx, CompactOptions{}); err != nil {
		t.Fatalf("Compact() error = %v", err)
	}
	assertStatistics(t, index.Statistics(), Statistics{
		Documents:            1,
		Segments:             1,
		PhysicalVectors:      1,
		LiveVectors:          1,
		MaxAllocatedVectorID: 3,
	})
	assertNearestDocument(t, index, []float32{20, 0}, "doc-a")

	snapshot, err := index.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	if len(snapshot.Segments) != 1 || len(snapshot.Segments[0].Rows) != 1 {
		t.Fatalf("compacted state has %d segments and %d rows, want 1 and 1",
			len(snapshot.Segments), len(snapshot.Segments[0].Rows))
	}
	if got := snapshot.Segments[0].Rows[0].VectorID; got != 3 {
		t.Fatalf("compaction changed vector ID to %d, want 3", got)
	}
	if snapshot.Revision.NextSegmentID != 4 {
		t.Fatalf("next segment ID after compaction = %d, want 4", snapshot.Revision.NextSegmentID)
	}
}

func TestIndexSearchDuringCommit(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	addTestDocument(t, index, "published", testChunk("published", "published-1", 0, 0))
	mustCommit(t, index)

	start := make(chan struct{})
	searchDone := make(chan error, 1)
	go func() {
		<-start
		for range 500 {
			result, err := index.Search(
				context.Background(),
				[][]float32{{0, 0}},
				1,
				QueryConfig{},
			)
			if err != nil {
				searchDone <- err
				return
			}
			if len(result.Hits) != 1 || result.Hits[0].DocID != "published" {
				searchDone <- fmt.Errorf("search hits = %+v, want published", result.Hits)
				return
			}
		}
		searchDone <- nil
	}()

	close(start)
	for n := 0; n < 6; n++ {
		name := fmt.Sprintf("pending-%d", n)
		docID := document.ID(name)
		addTestDocument(
			t,
			index,
			docID,
			testChunk(docID, ChunkID(name+"-1"), float32(100+n), 0),
		)
		mustCommit(t, index)
	}
	if err := <-searchDone; err != nil {
		t.Fatal(err)
	}
}

func TestCanceledCommitKeepsPreviousIndexViewVisible(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	addTestDocument(t, index, "published", testChunk("published", "published-1", 0, 0))
	mustCommit(t, index)
	addTestDocument(t, index, "pending", testChunk("pending", "pending-1", 10, 0))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := index.Commit(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Commit() error = %v, want context.Canceled", err)
	}
	assertNearestDocument(t, index, []float32{10, 0}, "published")
	if got := index.Statistics(); got.Documents != 2 || got.LiveVectors != 2 || got.PhysicalVectors != 2 {
		t.Fatalf("Statistics() after canceled commit = %+v", got)
	}

	mustCommit(t, index)
	assertNearestDocument(t, index, []float32{10, 0}, "pending")
}

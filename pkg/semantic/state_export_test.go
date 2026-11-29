package semantic

import (
	"context"
	"errors"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestCommittedIndexStateRestoreRoundTripPreservesCommittedIndex(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0), testChunk("doc-a", "a-2", 1, 0))
	addTestDocument(t, index, "doc-b", testChunk("doc-b", "b-1", 10, 0))
	mustCommit(t, index)

	state, err := index.ExportState(ctx)
	if err != nil {
		t.Fatalf("ExportState() error = %v", err)
	}
	if state.Revision != 2 || state.MaxAllocatedVectorID != 3 || state.NextSegmentID != 2 {
		t.Fatalf("ExportState() metadata = revision %d, max vector %d, next segment %d; want 2, 3, 2",
			state.Revision, state.MaxAllocatedVectorID, state.NextSegmentID)
	}
	if state.ID == (IndexID{}) {
		t.Fatal("ExportState() index ID is zero")
	}
	if len(state.Segments) != 1 || len(state.Segments[0].Rows) != 3 {
		t.Fatalf("ExportState() segments = %d with rows %d, want 1 with 3 rows",
			len(state.Segments), len(state.Segments[0].Rows))
	}

	restored, err := Restore(ctx, *state)
	if err != nil {
		t.Fatalf("Restore() error = %v", err)
	}
	assertStatistics(t, restored.Statistics(), Statistics{
		Documents:            2,
		Segments:             1,
		PhysicalVectors:      3,
		LiveVectors:          3,
		MaxAllocatedVectorID: 3,
	})
	assertNearestDocument(t, restored, []float32{0, 0}, "doc-a")

	addTestDocument(t, restored, "doc-c", testChunk("doc-c", "c-1", 20, 0))
	mustCommit(t, restored)

	continued, err := restored.ExportState(ctx)
	if err != nil {
		t.Fatalf("ExportState() after restore error = %v", err)
	}
	if continued.Revision != 3 || continued.MaxAllocatedVectorID != 4 || continued.NextSegmentID != 3 {
		t.Fatalf("continued metadata = revision %d, max vector %d, next segment %d; want 3, 4, 3",
			continued.Revision, continued.MaxAllocatedVectorID, continued.NextSegmentID)
	}
	if continued.ID != state.ID {
		t.Fatalf("continued index ID = %x, want %x", continued.ID, state.ID)
	}
	if len(continued.Segments) != 2 {
		t.Fatalf("continued segment count = %d, want 2", len(continued.Segments))
	}
	if got := continued.Segments[1].Rows[0].VectorID; got != 4 {
		t.Fatalf("continued vector ID = %d, want 4", got)
	}
}

func TestRestoreOwnsRowsAndLiveness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	mustCommit(t, index)
	state, err := index.ExportState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Restore(ctx, *state)
	if err != nil {
		t.Fatal(err)
	}

	state.Segments[0].Rows[0].Chunk.DocID = "changed"
	state.Segments[0].LivenessWords[0] = 0

	assertNearestDocument(t, restored, []float32{0, 0}, "doc-a")
	if got := restored.Statistics().LiveVectors; got != 1 {
		t.Fatalf("live vectors after input mutation = %d, want 1", got)
	}
}

func TestIndexExportStateReturnsIndependentRowsAndLiveness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	mustCommit(t, index)
	oldView := index.View()

	first, err := index.ExportState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := index.ExportState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first.Segments[0].Rows[0].Chunk.DocID = "changed"
	first.Segments[0].LivenessWords[0] = 0

	if got := second.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("second export document ID = %q, want doc-a", got)
	}
	if got := second.Segments[0].LivenessWords[0]; got != 1 {
		t.Fatalf("second export liveness = %#x, want 0x1", got)
	}
	oldIDs, err := oldView.DocumentIDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldIDs) != 1 || oldIDs[0] != "doc-a" {
		t.Fatalf("old view document IDs = %v, want [doc-a]", oldIDs)
	}

	addTestDocument(t, index, "doc-b", testChunk("doc-b", "b-1", 1, 0))
	mustCommit(t, index)
	assertDocumentIDs(t, index, []fts.DocID{"doc-a", "doc-b"})
	oldIDs, err = oldView.DocumentIDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldIDs) != 1 || oldIDs[0] != "doc-a" {
		t.Fatalf("old view after next commit = %v, want [doc-a]", oldIDs)
	}

	next, err := index.ExportState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := next.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("next export document ID = %q, want doc-a", got)
	}
	if got := next.Segments[0].LivenessWords[0]; got != 1 {
		t.Fatalf("next export liveness = %#x, want 0x1", got)
	}
}

func TestIndexExportStateRejectsPendingMutations(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))

	if _, err := index.ExportState(ctx); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("ExportState() error = %v, want %v", err, ErrPendingMutations)
	}
	if err := index.Compact(ctx); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("Compact() error = %v, want %v", err, ErrPendingMutations)
	}

	result, err := index.Search(ctx, [][]float32{{0, 0}}, 1, QueryConfig{})
	if err != nil {
		t.Fatalf("Search() before Commit error = %v", err)
	}
	if len(result.Hits) != 0 {
		t.Fatalf("Search() before Commit returned %d hits, want 0", len(result.Hits))
	}

	mustCommit(t, index)
	state, err := index.ExportState(ctx)
	if err != nil {
		t.Fatalf("ExportState() after Commit error = %v", err)
	}
	if state.Revision != 1 || len(state.Segments) != 1 {
		t.Fatalf("ExportState() after Commit = revision %d, segments %d; want 1, 1",
			state.Revision, len(state.Segments))
	}
}

func TestIndexCommitAndExportStateCommitsPendingRevision(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))

	state, err := index.CommitAndExportState(ctx)
	if err != nil {
		t.Fatalf("CommitAndExportState() error = %v", err)
	}
	if state.Revision != 1 || len(state.Segments) != 1 {
		t.Fatalf(
			"CommitAndExportState() = revision %d, segments %d; want 1, 1",
			state.Revision,
			len(state.Segments),
		)
	}
	if got := state.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("committed document = %q, want doc-a", got)
	}
	if _, err := index.ExportState(ctx); err != nil {
		t.Fatalf("ExportState() after CommitAndExportState error = %v", err)
	}
}

func TestIndexCommitWithStateRejectsCandidateWithoutPublishing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	rejected := errors.New("reject candidate")

	err := index.CommitWithState(ctx, func(state *CommittedIndexState) error {
		if state.Revision != 1 || state.MaxAllocatedVectorID != 1 ||
			state.NextSegmentID != 2 || len(state.Segments) != 1 {
			t.Fatalf(
				"candidate state = revision %d, max vector %d, next segment %d, segments %d; want 1, 1, 2, 1",
				state.Revision,
				state.MaxAllocatedVectorID,
				state.NextSegmentID,
				len(state.Segments),
			)
		}
		result, err := index.Search(
			ctx,
			[][]float32{{0, 0}},
			1,
			QueryConfig{},
		)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Hits) != 0 {
			t.Fatalf("Search() during accept returned hits %+v, want none", result.Hits)
		}
		return rejected
	})
	if !errors.Is(err, rejected) {
		t.Fatalf("CommitWithState() error = %v, want rejected candidate", err)
	}
	if _, err := index.ExportState(ctx); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("ExportState() after rejection error = %v, want ErrPendingMutations", err)
	}

	if err := index.CommitWithState(ctx, func(*CommittedIndexState) error { return nil }); err != nil {
		t.Fatal(err)
	}
	assertNearestDocument(t, index, []float32{0, 0}, "doc-a")
}

func TestIndexCommitWithStateReturnsDetachedRowsAndLiveness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	oldView := index.View()
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))

	if err := index.CommitWithState(ctx, func(state *CommittedIndexState) error {
		state.Segments[0].Rows[0].Chunk.DocID = "changed"
		state.Segments[0].LivenessWords[0] = 0
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	assertDocumentIDs(t, index, []fts.DocID{"doc-a"})
	oldIDs, err := oldView.DocumentIDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldIDs) != 0 {
		t.Fatalf("old view document IDs = %v, want empty", oldIDs)
	}

	next, err := index.ExportState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := next.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("next export document ID = %q, want doc-a", got)
	}
	if got := next.Segments[0].LivenessWords[0]; got != 1 {
		t.Fatalf("next export liveness = %#x, want 0x1", got)
	}
}

func TestIndexCommitWithStateRejectsNilCallback(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	if err := index.CommitWithState(context.Background(), nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("CommitWithState() error = %v, want ErrInvalidConfig", err)
	}
	if err := index.CommitWithState(nil, nil); !errors.Is(err, vector.ErrNilContext) {
		t.Fatalf("CommitWithState(nil) error = %v, want vector.ErrNilContext", err)
	}
}

func TestIndexCommitWithStatePublishesAfterAcceptedContextCancellation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))

	err := index.CommitWithState(ctx, func(*CommittedIndexState) error {
		cancel()
		return nil
	})
	if err != nil {
		t.Fatalf("CommitWithState() error = %v, want nil after acceptance", err)
	}
	assertNearestDocument(t, index, []float32{0, 0}, "doc-a")
}

func TestRestoreRejectsInvalidCommittedIndexState(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	mustCommit(t, index)
	valid, err := index.ExportState(context.Background())
	if err != nil {
		t.Fatalf("ExportState() error = %v", err)
	}

	tests := []struct {
		name    string
		mutate  func(*CommittedIndexState)
		wantErr error
	}{
		{
			name: "zero index ID",
			mutate: func(state *CommittedIndexState) {
				state.ID = IndexID{}
			},
			wantErr: ErrInternalState,
		},
		{
			name: "zero next segment ID",
			mutate: func(state *CommittedIndexState) {
				state.NextSegmentID = 0
			},
			wantErr: ErrInternalState,
		},
		{
			name: "allocated watermark below stored vector",
			mutate: func(state *CommittedIndexState) {
				state.MaxAllocatedVectorID = 0
			},
			wantErr: ErrInternalState,
		},
		{
			name: "invalid liveness word count",
			mutate: func(state *CommittedIndexState) {
				state.Segments[0].LivenessWords = nil
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "nil state index",
			mutate: func(state *CommittedIndexState) {
				state.Segments[0].Index = nil
			},
			wantErr: ErrInvalidSegment,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			state := cloneTestState(*valid)
			tt.mutate(&state)
			if _, err := Restore(context.Background(), state); !errors.Is(err, tt.wantErr) {
				t.Fatalf("Restore() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestRestoreRejectsCrossSegmentInvariantViolations(t *testing.T) {
	t.Parallel()

	multiSegment := newTestIndex(t)
	addTestDocument(t, multiSegment, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	mustCommit(t, multiSegment)
	addTestDocument(t, multiSegment, "doc-b", testChunk("doc-b", "b-1", 1, 0))
	mustCommit(t, multiSegment)
	multiSegmentState, err := multiSegment.ExportState(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	multiChunk := newTestIndex(t)
	addTestDocument(
		t,
		multiChunk,
		"doc-a",
		testChunk("doc-a", "a-1", 0, 0),
		testChunk("doc-a", "a-2", 1, 0),
	)
	mustCommit(t, multiChunk)
	multiChunkState, err := multiChunk.ExportState(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	staleRows := newTestIndex(t)
	addTestDocument(
		t,
		staleRows,
		"doc-a",
		testChunk("doc-a", "old-1", 0, 0),
		testChunk("doc-a", "old-2", 1, 0),
	)
	mustCommit(t, staleRows)
	replaceTestDocument(t, staleRows, "doc-a", testChunk("doc-a", "new-1", 2, 0))
	mustCommit(t, staleRows)
	staleState, err := staleRows.ExportState(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		base   CommittedIndexState
		mutate func(*CommittedIndexState)
		want   error
	}{
		{
			name: "duplicate segment ID",
			base: *multiSegmentState,
			mutate: func(state *CommittedIndexState) {
				state.Segments[1].ID = state.Segments[0].ID
			},
			want: ErrInvalidSegment,
		},
		{
			name: "global vector order includes stale rows",
			base: *staleState,
			mutate: func(state *CommittedIndexState) {
				state.Segments[1].Rows[0].VectorID = state.Segments[0].Rows[1].VectorID
			},
			want: ErrInvalidSegment,
		},
		{
			name: "local vector order within segment",
			base: *multiChunkState,
			mutate: func(state *CommittedIndexState) {
				state.Segments[0].Rows[1].VectorID = state.Segments[0].Rows[0].VectorID
			},
			want: ErrInvalidSegment,
		},
		{
			name: "physical row count differs from index",
			base: *multiChunkState,
			mutate: func(state *CommittedIndexState) {
				state.Segments[0].Rows = state.Segments[0].Rows[:1]
			},
			want: ErrInvalidSegment,
		},
		{
			name: "live document spans segments",
			base: *multiSegmentState,
			mutate: func(state *CommittedIndexState) {
				state.Segments[1].Rows[0].Chunk.DocID = state.Segments[0].Rows[0].Chunk.DocID
			},
			want: ErrInvalidSegment,
		},
		{
			name: "duplicate live chunk across segments",
			base: *multiSegmentState,
			mutate: func(state *CommittedIndexState) {
				state.Segments[1].Rows[0].Chunk = state.Segments[0].Rows[0].Chunk
			},
			want: ErrInvalidSegment,
		},
		{
			name: "non-contiguous document vector IDs",
			base: *multiChunkState,
			mutate: func(state *CommittedIndexState) {
				state.Segments[0].Rows[1].VectorID++
				state.MaxAllocatedVectorID++
			},
			want: ErrInvalidSegment,
		},
		{
			name: "next segment watermark not above stored ID",
			base: *multiSegmentState,
			mutate: func(state *CommittedIndexState) {
				state.NextSegmentID = state.Segments[1].ID
			},
			want: ErrInternalState,
		},
		{
			name: "invalid stale row metadata",
			base: *staleState,
			mutate: func(state *CommittedIndexState) {
				state.Segments[0].Rows[0].Chunk.ID = ""
			},
			want: ErrInvalidSegment,
		},
		{
			name: "duplicate stale chunks within segment",
			base: *staleState,
			mutate: func(state *CommittedIndexState) {
				state.Segments[0].Rows[1].Chunk.ID = state.Segments[0].Rows[0].Chunk.ID
			},
			want: ErrInvalidSegment,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			state := cloneTestState(tt.base)
			tt.mutate(&state)
			if _, err := Restore(context.Background(), state); !errors.Is(err, tt.want) {
				t.Fatalf("Restore() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func cloneTestState(state CommittedIndexState) CommittedIndexState {
	state.Segments = append([]SegmentState(nil), state.Segments...)
	for i := range state.Segments {
		state.Segments[i].Rows = append([]VectorRow(nil), state.Segments[i].Rows...)
		state.Segments[i].LivenessWords = append([]uint64(nil), state.Segments[i].LivenessWords...)
	}
	return state
}

func newTestIndex(t *testing.T) *Index {
	t.Helper()

	index, err := NewIndex(IndexConfig{
		Dimensions: 2,
		Metric:     vector.MetricL2Squared,
		Build:      hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 1},
		Operational: OperationalLimits{
			Capacity:       CapacityLimits{MaxLiveVectors: 32, MaxStaleVectors: 32, MaxSegments: 8},
			Ingestion:      IngestionLimits{MaxChunksPerDocument: 4},
			Search:         SearchLimits{MaxResults: 4, MaxCandidateChunks: 16, MaxChunksPerResult: 2},
			SearchDefaults: hnsw.SearchConfig{EfSearch: 8, VisitLimit: 32},
		},
	})
	if err != nil {
		t.Fatalf("NewIndex() error = %v", err)
	}
	return index
}

func testChunk(docID fts.DocID, chunkID ChunkID, values ...float32) ChunkEmbedding {
	return ChunkEmbedding{
		Ref: Ref{
			ID:        chunkID,
			DocID:     docID,
			Field:     "body",
			StartByte: 0,
			EndByte:   1,
		},
		Embedding: values,
	}
}

func addTestDocument(t *testing.T, index *Index, docID fts.DocID, chunks ...ChunkEmbedding) {
	t.Helper()
	if err := index.AddDocument(context.Background(), docID, chunks); err != nil {
		t.Fatalf("Add(%q) error = %v", docID, err)
	}
}

func replaceTestDocument(t *testing.T, index *Index, docID fts.DocID, chunks ...ChunkEmbedding) {
	t.Helper()
	if err := index.ReplaceDocument(context.Background(), docID, chunks); err != nil {
		t.Fatalf("Replace(%q) error = %v", docID, err)
	}
}

func mustCommit(t *testing.T, index *Index) {
	t.Helper()
	if err := index.Commit(context.Background()); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
}

func assertStatistics(t *testing.T, got, expected Statistics) {
	t.Helper()
	if got != expected {
		t.Fatalf("Statistics() = %+v, want %+v", got, expected)
	}
}

func assertNearestDocument(t *testing.T, index *Index, query []float32, expected fts.DocID) {
	t.Helper()
	result, err := index.Search(
		context.Background(),
		[][]float32{query},
		1,
		QueryConfig{},
	)
	if err != nil {
		t.Fatalf("Search() error = %v", err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != expected {
		t.Fatalf("Search() hits = %+v, want nearest document %q", result.Hits, expected)
	}
}

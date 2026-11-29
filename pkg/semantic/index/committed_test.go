package index

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestSaveRestoreRoundTripPreservesCommittedIndex(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0), testChunk("doc-a", "a-2", 1, 0))
	addTestDocument(t, index, "doc-b", testChunk("doc-b", "b-1", 10, 0))
	mustCommit(t, index)

	indexMetadata, segmentIndexes, err := index.CommittedData(ctx)
	if err != nil {
		t.Fatalf("CommittedData() error = %v", err)
	}
	if indexMetadata.IndexVersion != 2 || indexMetadata.MaxAllocatedVectorID != 3 || indexMetadata.NextSegmentID != 2 {
		t.Fatalf("CommittedData() metadata = revision %d, max vector %d, next segment %d; want 2, 3, 2",
			indexMetadata.IndexVersion, indexMetadata.MaxAllocatedVectorID, indexMetadata.NextSegmentID)
	}
	if indexMetadata.ID == (IndexID{}) {
		t.Fatal("CommittedData() index ID is zero")
	}
	if len(indexMetadata.Segments) != 1 || len(indexMetadata.Segments[0].Rows) != 3 {
		t.Fatalf("CommittedData() segments = %d with rows %d, want 1 with 3 rows",
			len(indexMetadata.Segments), len(indexMetadata.Segments[0].Rows))
	}

	restored, err := Restore(ctx, indexMetadata, segmentIndexes)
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

	continued, _, err := restored.CommittedData(ctx)
	if err != nil {
		t.Fatalf("CommittedData() after restore error = %v", err)
	}
	if continued.IndexVersion != 3 || continued.MaxAllocatedVectorID != 4 || continued.NextSegmentID != 3 {
		t.Fatalf("continued metadata = revision %d, max vector %d, next segment %d; want 3, 4, 3",
			continued.IndexVersion, continued.MaxAllocatedVectorID, continued.NextSegmentID)
	}
	if continued.ID != indexMetadata.ID {
		t.Fatalf("continued index ID = %x, want %x", continued.ID, indexMetadata.ID)
	}
	if len(continued.Segments) != 2 {
		t.Fatalf("continued segment count = %d, want 2", len(continued.Segments))
	}
	if got := continued.Segments[1].Rows[0].VectorID; got != 4 {
		t.Fatalf("continued vector ID = %d, want 4", got)
	}
}

func TestCommittedDataVersionAdvancesWithoutChangingSegment(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	idx := newTestIndex(t)
	addTestDocument(t, idx, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	addTestDocument(t, idx, "doc-b", testChunk("doc-b", "b-1", 1, 0))
	mustCommit(t, idx)
	before, beforeGraphs, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.DeleteDocument(ctx, "doc-a"); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, idx)
	after, afterGraphs, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.IndexVersion != before.IndexVersion+1 {
		t.Fatalf("index version after deletion = %d, want %d", after.IndexVersion, before.IndexVersion+1)
	}
	if len(after.Segments) != 1 || after.Segments[0].ID != before.Segments[0].ID ||
		!slices.Equal(afterGraphs, beforeGraphs) {
		t.Fatal("deletion changed the physical segment")
	}
	if slices.Equal(after.Segments[0].LivenessWords, before.Segments[0].LivenessWords) {
		t.Fatal("deletion did not change liveness")
	}
}

func TestRestoreOwnsRowsAndLiveness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	mustCommit(t, index)
	indexMetadata, segmentIndexes, err := index.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Restore(ctx, indexMetadata, segmentIndexes)
	if err != nil {
		t.Fatal(err)
	}

	indexMetadata.Segments[0].Rows[0].Chunk.DocID = "changed"
	indexMetadata.Segments[0].LivenessWords[0] = 0

	assertNearestDocument(t, restored, []float32{0, 0}, "doc-a")
	if got := restored.Statistics().LiveVectors; got != 1 {
		t.Fatalf("live vectors after input mutation = %d, want 1", got)
	}
}

func TestIndexSaveReturnsIndependentRowsAndLiveness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	mustCommit(t, index)
	oldView := index.View()

	first, _, err := index.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := index.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	first.Segments[0].Rows[0].Chunk.DocID = "changed"
	first.Segments[0].LivenessWords[0] = 0

	if got := second.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("second save document ID = %q, want doc-a", got)
	}
	if got := second.Segments[0].LivenessWords[0]; got != 1 {
		t.Fatalf("second save liveness = %#x, want 0x1", got)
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

	next, _, err := index.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := next.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("next save document ID = %q, want doc-a", got)
	}
	if got := next.Segments[0].LivenessWords[0]; got != 1 {
		t.Fatalf("next save liveness = %#x, want 0x1", got)
	}
}

func TestIndexSaveRejectsPendingMutations(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))

	if _, _, err := index.CommittedData(ctx); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("CommittedData() error = %v, want %v", err, ErrPendingMutations)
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
	indexMetadata, _, err := index.CommittedData(ctx)
	if err != nil {
		t.Fatalf("CommittedData() after Commit error = %v", err)
	}
	if indexMetadata.IndexVersion != 1 || len(indexMetadata.Segments) != 1 {
		t.Fatalf("CommittedData() after Commit = revision %d, segments %d; want 1, 1",
			indexMetadata.IndexVersion, len(indexMetadata.Segments))
	}
}

func TestCommitPassesPreparedRevisionToCallback(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))

	var indexMetadata IndexMetadata
	err := index.Commit(ctx, func(metadata IndexMetadata, _ []*hnsw.Index) error {
		indexMetadata = metadata
		return nil
	})
	if err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	if indexMetadata.IndexVersion != 1 || len(indexMetadata.Segments) != 1 {
		t.Fatalf(
			"saved revision %d, segments %d; want 1, 1",
			indexMetadata.IndexVersion,
			len(indexMetadata.Segments),
		)
	}
	if got := indexMetadata.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("committed document = %q, want doc-a", got)
	}
	if _, _, err := index.CommittedData(ctx); err != nil {
		t.Fatalf("CommittedData() after Commit error = %v", err)
	}
}

func TestCommitCallbackRejectsCandidateWithoutPublishing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	rejected := errors.New("reject candidate")

	err := index.Commit(ctx, func(indexMetadata IndexMetadata, _ []*hnsw.Index) error {
		if indexMetadata.IndexVersion != 1 || indexMetadata.MaxAllocatedVectorID != 1 ||
			indexMetadata.NextSegmentID != 2 || len(indexMetadata.Segments) != 1 {
			t.Fatalf(
				"candidate state = revision %d, max vector %d, next segment %d, segments %d; want 1, 1, 2, 1",
				indexMetadata.IndexVersion,
				indexMetadata.MaxAllocatedVectorID,
				indexMetadata.NextSegmentID,
				len(indexMetadata.Segments),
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
		t.Fatalf("Commit() error = %v, want rejected candidate", err)
	}
	if _, _, err := index.CommittedData(ctx); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("CommittedData() after rejection error = %v, want ErrPendingMutations", err)
	}

	if err := index.Commit(ctx, func(IndexMetadata, []*hnsw.Index) error { return nil }); err != nil {
		t.Fatal(err)
	}
	assertNearestDocument(t, index, []float32{0, 0}, "doc-a")
}

func TestCommitCallbackReceivesDetachedRowsAndLiveness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	oldView := index.View()
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))

	if err := index.Commit(ctx, func(indexMetadata IndexMetadata, _ []*hnsw.Index) error {
		indexMetadata.Segments[0].Rows[0].Chunk.DocID = "changed"
		indexMetadata.Segments[0].LivenessWords[0] = 0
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

	next, _, err := index.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := next.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("next save document ID = %q, want doc-a", got)
	}
	if got := next.Segments[0].LivenessWords[0]; got != 1 {
		t.Fatalf("next save liveness = %#x, want 0x1", got)
	}
}

func TestCommitRejectsInvalidCallbacks(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	if err := index.Commit(t.Context(), nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Commit(ctx, nil) error = %v, want ErrInvalidConfig", err)
	}
	if err := index.Commit(nil, nil); !errors.Is(err, vector.ErrNilContext) {
		t.Fatalf("Commit(nil, nil) error = %v, want vector.ErrNilContext", err)
	}
	callback := func(IndexMetadata, []*hnsw.Index) error {
		t.Fatal("Commit invoked a callback with multiple callbacks supplied")
		return nil
	}
	if err := index.Commit(t.Context(), callback, callback); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Commit(ctx, callback, callback) error = %v, want ErrInvalidConfig", err)
	}
}

func TestCommitPublishesAfterAcceptedContextCancellation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))

	err := index.Commit(ctx, func(IndexMetadata, []*hnsw.Index) error {
		cancel()
		return nil
	})
	if err != nil {
		t.Fatalf("Commit() error = %v, want nil after acceptance", err)
	}
	assertNearestDocument(t, index, []float32{0, 0}, "doc-a")
}

func TestRestoreValidatesReferenceMetadata(t *testing.T) {
	ctx := t.Context()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	mustCommit(t, index)
	valid, segmentIndexes, err := index.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*Ref)
		want error
	}{
		{"document utf-8", func(r *Ref) { r.DocID = "\xff" }, ErrInvalidSegment},
		{"chunk utf-8", func(r *Ref) { r.ID = "\xff" }, ErrInvalidSegment},
		{"field utf-8", func(r *Ref) { r.Field = "\xff" }, ErrInvalidSegment},
		{"empty field", func(r *Ref) { r.Field = "" }, ErrInvalidSegment},
		{"reversed range", func(r *Ref) { r.StartByte = r.EndByte + 1 }, ErrInvalidSegment},
		{"unicode", func(r *Ref) { r.DocID, r.ID, r.Field = "文書", "断片", "本文" }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, word := range []uint64{0, 1} {
				indexMetadata := cloneGenerationState(valid)
				indexMetadata.Segments[0].LivenessWords[0] = word
				tc.edit(&indexMetadata.Segments[0].Rows[0].Chunk)
				if _, err := Restore(ctx, indexMetadata, segmentIndexes); !errors.Is(err, tc.want) {
					t.Errorf("Restore(liveness=%d) = %v, want %v", word, err, tc.want)
				}
			}
		})
	}
}

func TestRestoreValidatesBuildIdentity(t *testing.T) {
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	mustCommit(t, index)
	valid, segmentIndexes, err := index.CommittedData(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*hnsw.BuildConfig)
	}{
		{"neighbors", func(c *hnsw.BuildConfig) {
			if c.MaxNeighbors > 2 {
				c.MaxNeighbors--
			} else {
				c.MaxNeighbors++
			}
		}},
		{"construction", func(c *hnsw.BuildConfig) { c.EfConstruction++ }},
		{"seed", func(c *hnsw.BuildConfig) { c.Seed++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			indexMetadata := valid
			tc.edit(&indexMetadata.Config.Build)
			if err := indexMetadata.Config.ValidateCanonical(); err != nil {
				t.Fatalf("fixture config: %v", err)
			}
			if _, err := Restore(t.Context(), indexMetadata, segmentIndexes); !errors.Is(err, ErrInvalidSegment) {
				t.Fatalf("Restore() = %v, want ErrInvalidSegment", err)
			}
		})
	}
}

func TestRestoreRejectsInvalidInputs(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 0))
	mustCommit(t, index)
	valid, segmentIndexes, err := index.CommittedData(context.Background())
	if err != nil {
		t.Fatalf("CommittedData() error = %v", err)
	}

	tests := []struct {
		name    string
		mutate  func(*IndexMetadata, *[]*hnsw.Index)
		wantErr error
	}{
		{
			name: "zero index ID",
			mutate: func(indexMetadata *IndexMetadata, _ *[]*hnsw.Index) {
				indexMetadata.ID = IndexID{}
			},
			wantErr: ErrInternalState,
		},
		{
			name: "zero next segment ID",
			mutate: func(indexMetadata *IndexMetadata, _ *[]*hnsw.Index) {
				indexMetadata.NextSegmentID = 0
			},
			wantErr: ErrInternalState,
		},
		{
			name: "allocated watermark below stored vector",
			mutate: func(indexMetadata *IndexMetadata, _ *[]*hnsw.Index) {
				indexMetadata.MaxAllocatedVectorID = 0
			},
			wantErr: ErrInternalState,
		},
		{
			name: "invalid liveness word count",
			mutate: func(indexMetadata *IndexMetadata, _ *[]*hnsw.Index) {
				indexMetadata.Segments[0].LivenessWords = nil
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "nil physical index",
			mutate: func(_ *IndexMetadata, indexes *[]*hnsw.Index) {
				(*indexes)[0] = nil
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name:    "missing physical index entry",
			mutate:  func(_ *IndexMetadata, indexes *[]*hnsw.Index) { (*indexes) = nil },
			wantErr: ErrInvalidSegment,
		},
		{
			name: "extra physical index entry",
			mutate: func(_ *IndexMetadata, indexes *[]*hnsw.Index) {
				(*indexes) = append((*indexes), (*indexes)[0])
			},
			wantErr: ErrInvalidSegment,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			indexMetadata := cloneGenerationState(valid)
			indexes := slices.Clone(segmentIndexes)
			tt.mutate(&indexMetadata, &indexes)
			if _, err := Restore(context.Background(), indexMetadata, indexes); !errors.Is(err, tt.wantErr) {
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
	multiSegmentMetadata, multiSegmentIndexes, err := multiSegment.CommittedData(context.Background())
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
	multiChunkMetadata, multiChunkIndexes, err := multiChunk.CommittedData(context.Background())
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
	staleMetadata, staleIndexes, err := staleRows.CommittedData(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name    string
		base    IndexMetadata
		indexes []*hnsw.Index
		mutate  func(*IndexMetadata)
		want    error
	}{
		{
			name:    "duplicate segment ID",
			base:    multiSegmentMetadata,
			indexes: multiSegmentIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.Segments[1].ID = indexMetadata.Segments[0].ID
			},
			want: ErrInvalidSegment,
		},
		{
			name:    "global vector order includes stale rows",
			base:    staleMetadata,
			indexes: staleIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.Segments[1].Rows[0].VectorID = indexMetadata.Segments[0].Rows[1].VectorID
			},
			want: ErrInvalidSegment,
		},
		{
			name:    "local vector order within segment",
			base:    multiChunkMetadata,
			indexes: multiChunkIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.Segments[0].Rows[1].VectorID = indexMetadata.Segments[0].Rows[0].VectorID
			},
			want: ErrInvalidSegment,
		},
		{
			name:    "physical row count differs from index",
			base:    multiChunkMetadata,
			indexes: multiChunkIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.Segments[0].Rows = indexMetadata.Segments[0].Rows[:1]
			},
			want: ErrInvalidSegment,
		},
		{
			name:    "live document spans segments",
			base:    multiSegmentMetadata,
			indexes: multiSegmentIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.Segments[1].Rows[0].Chunk.DocID = indexMetadata.Segments[0].Rows[0].Chunk.DocID
			},
			want: ErrInvalidSegment,
		},
		{
			name:    "duplicate live chunk across segments",
			base:    multiSegmentMetadata,
			indexes: multiSegmentIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.Segments[1].Rows[0].Chunk = indexMetadata.Segments[0].Rows[0].Chunk
			},
			want: ErrInvalidSegment,
		},
		{
			name:    "non-contiguous document vector IDs",
			base:    multiChunkMetadata,
			indexes: multiChunkIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.Segments[0].Rows[1].VectorID++
				indexMetadata.MaxAllocatedVectorID++
			},
			want: ErrInvalidSegment,
		},
		{
			name:    "next segment watermark not above stored ID",
			base:    multiSegmentMetadata,
			indexes: multiSegmentIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.NextSegmentID = indexMetadata.Segments[1].ID
			},
			want: ErrInternalState,
		},
		{
			name:    "invalid stale row metadata",
			base:    staleMetadata,
			indexes: staleIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.Segments[0].Rows[0].Chunk.ID = ""
			},
			want: ErrInvalidSegment,
		},
		{
			name:    "duplicate stale chunks within segment",
			base:    staleMetadata,
			indexes: staleIndexes,
			mutate: func(indexMetadata *IndexMetadata) {
				indexMetadata.Segments[0].Rows[1].Chunk.ID = indexMetadata.Segments[0].Rows[0].Chunk.ID
			},
			want: ErrInvalidSegment,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			indexMetadata := cloneGenerationState(tt.base)
			tt.mutate(&indexMetadata)
			if _, err := Restore(context.Background(), indexMetadata, tt.indexes); !errors.Is(err, tt.want) {
				t.Fatalf("Restore() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func newTestIndex(t *testing.T) *Index {
	t.Helper()

	index, err := New(Config{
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
		t.Fatalf("New() error = %v", err)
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

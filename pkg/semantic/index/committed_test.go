package index

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestSnapshotRestoreRoundTripPreservesCommittedIndex(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1), testChunk("doc-a", "a-2", 1, 1))
	addTestDocument(t, index, "doc-b", testChunk("doc-b", "b-1", 10, 1))
	mustCommit(t, index)

	snapshot, err := capture(ctx, index)
	if err != nil {
		t.Fatalf("indexSnapshot() error = %v", err)
	}
	if snapshot.Revision.IndexVersion != 2 || snapshot.Revision.MaxAllocatedVectorID != 3 || snapshot.Revision.NextSegmentID != 2 {
		t.Fatalf("indexSnapshot() metadata = revision %d, max vector %d, next segment %d; want 2, 3, 2",
			snapshot.Revision.IndexVersion, snapshot.Revision.MaxAllocatedVectorID, snapshot.Revision.NextSegmentID)
	}
	if snapshot.Revision.ID == (IndexID{}) {
		t.Fatal("indexSnapshot() index ID is zero")
	}
	if len(snapshot.Segments) != 1 || len(snapshot.Segments[0].Rows) != 3 {
		t.Fatalf("indexSnapshot() segments = %d with rows %d, want 1 with 3 rows",
			len(snapshot.Segments), len(snapshot.Segments[0].Rows))
	}

	restored, err := restore(ctx, snapshot)
	if err != nil {
		t.Fatalf("restore() error = %v", err)
	}
	assertStatistics(t, restored.Statistics(), Statistics{
		Documents:            2,
		Segments:             1,
		PhysicalVectors:      3,
		LiveVectors:          3,
		MaxAllocatedVectorID: 3,
	})
	assertNearestDocument(t, restored, []float32{0, 1}, "doc-a")

	addTestDocument(t, restored, "doc-c", testChunk("doc-c", "c-1", 20, 1))
	mustCommit(t, restored)

	continued, err := capture(ctx, restored)
	if err != nil {
		t.Fatalf("indexSnapshot() after restore error = %v", err)
	}
	if continued.Revision.IndexVersion != 3 || continued.Revision.MaxAllocatedVectorID != 4 || continued.Revision.NextSegmentID != 3 {
		t.Fatalf("continued metadata = revision %d, max vector %d, next segment %d; want 3, 4, 3",
			continued.Revision.IndexVersion, continued.Revision.MaxAllocatedVectorID, continued.Revision.NextSegmentID)
	}
	if continued.Revision.ID != snapshot.Revision.ID {
		t.Fatalf("continued index ID = %x, want %x", continued.Revision.ID, snapshot.Revision.ID)
	}
	if len(continued.Segments) != 2 {
		t.Fatalf("continued segment count = %d, want 2", len(continued.Segments))
	}
	if got := continued.Segments[1].Rows[0].VectorID; got != 4 {
		t.Fatalf("continued vector ID = %d, want 4", got)
	}
}

func TestSnapshotMetadataProjectsSegmentsInOrder(t *testing.T) {
	t.Parallel()
	idx := compactionTestIndex(t, 3)
	snapshot, err := capture(t.Context(), idx)
	if err != nil {
		t.Fatal(err)
	}
	metadata := snapshot.Metadata()
	if metadata.indexRevision != snapshot.Revision || len(metadata.Segments) != len(snapshot.Segments) {
		t.Fatal("metadata projection changed the header or segment count")
	}
	for i, segment := range snapshot.Segments {
		got := metadata.Segments[i]
		if got.ID != segment.ID || len(got.Rows) != len(segment.Rows) || len(got.LivenessWords) != len(segment.LivenessWords) {
			t.Fatalf("metadata projection changed segment %d", i)
		}
		if &got.Rows[0] != &segment.Rows[0] || &got.LivenessWords[0] != &segment.LivenessWords[0] {
			t.Fatalf("metadata projection copied rows or liveness for segment %d", i)
		}
	}
}

func TestSnapshotVersionAdvancesWithoutChangingSegment(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	idx := newTestIndex(t)
	addTestDocument(t, idx, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	addTestDocument(t, idx, "doc-b", testChunk("doc-b", "b-1", 1, 1))
	mustCommit(t, idx)
	before, err := capture(ctx, idx)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.DeleteDocument(ctx, "doc-a"); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, idx)
	after, err := capture(ctx, idx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Revision.IndexVersion != before.Revision.IndexVersion+1 {
		t.Fatalf("index version after deletion = %d, want %d", after.Revision.IndexVersion, before.Revision.IndexVersion+1)
	}
	if len(after.Segments) != 1 || after.Segments[0].ID != before.Segments[0].ID ||
		after.Segments[0].Index.Identity() != before.Segments[0].Index.Identity() {
		t.Fatal("deletion changed the physical segment")
	}
	if slices.Equal(after.Segments[0].LivenessWords, before.Segments[0].LivenessWords) {
		t.Fatal("deletion did not change liveness")
	}
}

func TestSnapshotAndRestoreOwnGraphHandles(t *testing.T) {
	ctx := t.Context()
	idx := compactionTestIndex(t, 2)
	snapshot, err := capture(ctx, idx)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := restore(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	first := snapshot.Segments[0].Index.Identity()
	*snapshot.Segments[0].Index = *snapshot.Segments[1].Index
	for _, current := range []Index{idx, restored} {
		got, err := capture(ctx, current)
		if err != nil || got.Segments[0].Index.Identity() != first {
			t.Errorf("replacing snapshot graph changed live segment: %v", err)
		}
	}
}

func TestRestoreOwnsRowsAndLiveness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	mustCommit(t, index)
	snapshot, err := capture(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := restore(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}

	snapshot.Segments[0].Rows[0].Chunk.DocID = "changed"
	snapshot.Segments[0].LivenessWords[0] = 0

	assertNearestDocument(t, restored, []float32{0, 1}, "doc-a")
	if got := restored.Statistics().LiveVectors; got != 1 {
		t.Fatalf("live vectors after input mutation = %d, want 1", got)
	}
}

func TestIndexSnapshotReturnsIndependentRowsAndLiveness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	mustCommit(t, index)
	oldView := index.View()

	first, err := capture(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	second, err := capture(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	first.Segments[0].Rows[0].Chunk.DocID = "changed"
	first.Segments[0].LivenessWords[0] = 0

	if got := second.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("second snapshot document ID = %q, want doc-a", got)
	}
	if got := second.Segments[0].LivenessWords[0]; got != 1 {
		t.Fatalf("second snapshot liveness = %#x, want 0x1", got)
	}
	oldIDs, err := oldView.DocumentIDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldIDs) != 1 || oldIDs[0] != "doc-a" {
		t.Fatalf("old view document IDs = %v, want [doc-a]", oldIDs)
	}

	addTestDocument(t, index, "doc-b", testChunk("doc-b", "b-1", 1, 1))
	mustCommit(t, index)
	assertDocumentIDs(t, index, []document.ID{"doc-a", "doc-b"})
	oldIDs, err = oldView.DocumentIDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldIDs) != 1 || oldIDs[0] != "doc-a" {
		t.Fatalf("old view after next commit = %v, want [doc-a]", oldIDs)
	}

	next, err := capture(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	if got := next.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("next snapshot document ID = %q, want doc-a", got)
	}
	if got := next.Segments[0].LivenessWords[0]; got != 1 {
		t.Fatalf("next snapshot liveness = %#x, want 0x1", got)
	}
}

func TestIndexSnapshotRejectsPendingMutations(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))

	if _, err := capture(ctx, index); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("indexSnapshot() error = %v, want %v", err, ErrPendingMutations)
	}
	if _, err := index.Compact(ctx, CompactOptions{}); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("Compact() error = %v, want %v", err, ErrPendingMutations)
	}

	result, err := index.Search(ctx, [][]float32{{0, 1}}, 1, QueryConfig{})
	if err != nil {
		t.Fatalf("Search() before Commit error = %v", err)
	}
	if len(result.Hits) != 0 {
		t.Fatalf("Search() before Commit returned %d hits, want 0", len(result.Hits))
	}

	mustCommit(t, index)
	snapshot, err := capture(ctx, index)
	if err != nil {
		t.Fatalf("indexSnapshot() after Commit error = %v", err)
	}
	if snapshot.Revision.IndexVersion != 1 || len(snapshot.Segments) != 1 {
		t.Fatalf("indexSnapshot() after Commit = revision %d, segments %d; want 1, 1",
			snapshot.Revision.IndexVersion, len(snapshot.Segments))
	}
}

func TestCommitPassesPreparedRevisionToPersistence(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	var snapshot indexSnapshot
	store := &testPersistence{save: func(metadata indexSnapshot) error {
		snapshot = metadata
		return nil
	}}
	index := newTestIndex(t, store)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	err := index.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	if snapshot.Revision.IndexVersion != 1 || len(snapshot.Segments) != 1 {
		t.Fatalf(
			"saved revision %d, segments %d; want 1, 1",
			snapshot.Revision.IndexVersion,
			len(snapshot.Segments),
		)
	}
	if got := snapshot.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("committed document = %q, want doc-a", got)
	}
	if _, err := capture(ctx, index); err != nil {
		t.Fatalf("indexSnapshot() after Commit error = %v", err)
	}
}

func TestCommitRejectedPreservesPending(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := &testPersistence{}
	index := newTestIndex(t, store)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	rejected := errors.New("reject candidate")
	old := index.currentView()
	var revision indexRevision

	store.save = func(snapshot indexSnapshot) error {
		revision = snapshot.Revision
		if snapshot.Revision.IndexVersion != 1 || snapshot.Revision.MaxAllocatedVectorID != 1 ||
			snapshot.Revision.NextSegmentID != 2 || len(snapshot.Segments) != 1 {
			t.Fatalf(
				"candidate state = revision %d, max vector %d, next segment %d, segments %d; want 1, 1, 2, 1",
				snapshot.Revision.IndexVersion,
				snapshot.Revision.MaxAllocatedVectorID,
				snapshot.Revision.NextSegmentID,
				len(snapshot.Segments),
			)
		}
		result, err := index.Search(
			ctx,
			[][]float32{{0, 1}},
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
	}
	if err := index.Commit(ctx); !errors.Is(err, rejected) {
		t.Fatalf("Commit() error = %v, want rejected candidate", err)
	}
	if _, err := capture(ctx, index); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("indexSnapshot() after rejection error = %v, want ErrPendingMutations", err)
	}

	if index.currentView() != old {
		t.Fatal("rejection replaced the committed view")
	}
	store.save = func(s indexSnapshot) error {
		if s.Revision != revision {
			t.Fatalf("retry revision = %+v, want %+v", s.Revision, revision)
		}
		return nil
	}
	if err := index.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertNearestDocument(t, index, []float32{0, 1}, "doc-a")
}

func TestCommitSaveBlocksMutationButAllowsSearch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		store := &testPersistence{}
		i := newTestIndex(t, store)
		addTestDocument(t, i, "old", testChunk("old", "a", 1, 1))
		mustCommit(t, i)
		addTestDocument(t, i, "new", testChunk("new", "b", 0, 1))
		deleted := make(chan error, 1)
		store.save = func(indexSnapshot) error {
			go func() { deleted <- i.DeleteDocument(ctx, "old") }()
			synctest.Wait()
			select {
			case err := <-deleted:
				t.Fatalf("mutation finished inside callback: %v", err)
			default:
			}
			assertNearestDocument(t, i, []float32{0, 1}, "old")
			return nil
		}
		if err := i.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-deleted; err != nil {
			t.Fatal(err)
		}
		assertNearestDocument(t, i, []float32{0, 1}, "new")
	})
}

func TestCommitSaveReceivesDetachedRowsAndLiveness(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := &testPersistence{}
	index := newTestIndex(t, store)
	oldView := index.View()
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))

	store.save = func(snapshot indexSnapshot) error {
		snapshot.Segments[0].Rows[0].Chunk.DocID = "changed"
		snapshot.Segments[0].LivenessWords[0] = 0
		return nil
	}
	if err := index.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertDocumentIDs(t, index, []document.ID{"doc-a"})
	oldIDs, err := oldView.DocumentIDs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldIDs) != 0 {
		t.Fatalf("old view document IDs = %v, want empty", oldIDs)
	}

	next, err := capture(ctx, index)
	if err != nil {
		t.Fatal(err)
	}
	if got := next.Segments[0].Rows[0].Chunk.DocID; got != "doc-a" {
		t.Fatalf("next snapshot document ID = %q, want doc-a", got)
	}
	if got := next.Segments[0].LivenessWords[0]; got != 1 {
		t.Fatalf("next snapshot liveness = %#x, want 0x1", got)
	}
}

func TestCommitRejectsNilContext(t *testing.T) {
	index := newTestIndex(t)
	if err := index.Commit(nil); !errors.Is(err, vector.ErrNilContext) {
		t.Fatalf("Commit(nil) error = %v, want vector.ErrNilContext", err)
	}
}

func TestApplyCandidateRejectsBeforeSave(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"stale segment cursor", ErrInternalState},
		{"canceled empty candidate", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &testPersistence{}
			i := newTestIndex(t, store)
			old := i.currentView()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if err := i.acquireWriter(ctx); err != nil {
				t.Fatal(err)
			}
			defer i.releaseWriter()
			candidate, err := i.prepareCommitCandidate(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == context.Canceled {
				cancel()
			} else {
				candidate.preconditions.segmentID++
			}
			err = i.applyCandidate(ctx, candidate)
			if !errors.Is(err, tc.want) || i.currentView() != old || store.calls != 0 {
				t.Fatalf("publish error = %v, want %v and unchanged view", err, tc.want)
			}
		})
	}
}

func TestCommitPublishesAfterAcceptedContextCancellation(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	store := &testPersistence{save: func(indexSnapshot) error {
		cancel()
		return nil
	}}
	index := newTestIndex(t, store)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	err := index.Commit(ctx)
	if err != nil {
		t.Fatalf("Commit() error = %v, want nil after acceptance", err)
	}
	assertNearestDocument(t, index, []float32{0, 1}, "doc-a")
}

func TestRestoreValidatesReferenceMetadata(t *testing.T) {
	ctx := t.Context()
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	mustCommit(t, index)
	valid, err := capture(ctx, index)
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
				snapshot := cloneTestSnapshot(valid)
				snapshot.Segments[0].LivenessWords[0] = word
				tc.edit(&snapshot.Segments[0].Rows[0].Chunk)
				if _, err := restore(ctx, snapshot); !errors.Is(err, tc.want) {
					t.Errorf("restore(liveness=%d) = %v, want %v", word, err, tc.want)
				}
			}
		})
	}
}

func TestRestoreValidatesBuildIdentity(t *testing.T) {
	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	mustCommit(t, index)
	valid, err := capture(t.Context(), index)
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
			snapshot := valid
			tc.edit(&snapshot.Revision.Config.Build)
			if err := snapshot.Revision.Config.ValidateCanonical(); err != nil {
				t.Fatalf("fixture config: %v", err)
			}
			if _, err := restore(t.Context(), snapshot); !errors.Is(err, ErrInvalidSegment) {
				t.Fatalf("restore() = %v, want ErrInvalidSegment", err)
			}
		})
	}
}

func TestRestoreRejectsInvalidInputs(t *testing.T) {
	t.Parallel()

	index := newTestIndex(t)
	addTestDocument(t, index, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	mustCommit(t, index)
	valid, err := capture(context.Background(), index)
	if err != nil {
		t.Fatalf("indexSnapshot() error = %v", err)
	}

	tests := []struct {
		name    string
		mutate  func(*indexSnapshot)
		wantErr error
	}{
		{
			name: "zero index ID",
			mutate: func(snapshot *indexSnapshot) {
				snapshot.Revision.ID = IndexID{}
			},
			wantErr: ErrInternalState,
		},
		{
			name: "zero next segment ID",
			mutate: func(snapshot *indexSnapshot) {
				snapshot.Revision.NextSegmentID = 0
			},
			wantErr: ErrInternalState,
		},
		{
			name: "allocated watermark below stored vector",
			mutate: func(snapshot *indexSnapshot) {
				snapshot.Revision.MaxAllocatedVectorID = 0
			},
			wantErr: ErrInternalState,
		},
		{
			name: "invalid liveness word count",
			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[0].LivenessWords = nil
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name: "missing graph",
			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[0].Index = nil
			},
			wantErr: ErrInvalidSegment,
		},
		{
			name:    "empty segment pair",
			mutate:  func(snapshot *indexSnapshot) { snapshot.Segments[0] = segmentSnapshot{} },
			wantErr: ErrInvalidSegment,
		},
		{
			name: "extra graph without metadata",
			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments = append(snapshot.Segments, segmentSnapshot{Index: snapshot.Segments[0].Index})
			},
			wantErr: ErrInvalidSegment,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			snapshot := cloneTestSnapshot(valid)
			tt.mutate(&snapshot)
			if _, err := restore(context.Background(), snapshot); !errors.Is(err, tt.wantErr) {
				t.Fatalf("restore() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestRestoreRejectsCrossSegmentInvariantViolations(t *testing.T) {
	t.Parallel()

	multiSegment := newTestIndex(t)
	addTestDocument(t, multiSegment, "doc-a", testChunk("doc-a", "a-1", 0, 1))
	mustCommit(t, multiSegment)
	addTestDocument(t, multiSegment, "doc-b", testChunk("doc-b", "b-1", 1, 1))
	mustCommit(t, multiSegment)
	multiSegmentSnapshot, err := capture(context.Background(), multiSegment)
	if err != nil {
		t.Fatal(err)
	}

	multiChunk := newTestIndex(t)
	addTestDocument(
		t,
		multiChunk,
		"doc-a",
		testChunk("doc-a", "a-1", 0, 1),
		testChunk("doc-a", "a-2", 1, 1),
	)
	mustCommit(t, multiChunk)
	multiChunkSnapshot, err := capture(context.Background(), multiChunk)
	if err != nil {
		t.Fatal(err)
	}

	staleRows := newTestIndex(t)
	addTestDocument(
		t,
		staleRows,
		"doc-a",
		testChunk("doc-a", "old-1", 0, 1),
		testChunk("doc-a", "old-2", 1, 1),
	)
	mustCommit(t, staleRows)
	replaceTestDocument(t, staleRows, "doc-a", testChunk("doc-a", "new-1", 2, 1))
	mustCommit(t, staleRows)
	staleSnapshot, err := capture(context.Background(), staleRows)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		base indexSnapshot

		mutate func(*indexSnapshot)
		want   error
	}{
		{
			name: "duplicate segment ID",
			base: multiSegmentSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[1].ID = snapshot.Segments[0].ID
			},
			want: ErrInvalidSegment,
		},
		{
			name: "global vector order includes stale rows",
			base: staleSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[1].Rows[0].VectorID = snapshot.Segments[0].Rows[1].VectorID
			},
			want: ErrInvalidSegment,
		},
		{
			name: "local vector order within segment",
			base: multiChunkSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[0].Rows[1].VectorID = snapshot.Segments[0].Rows[0].VectorID
			},
			want: ErrInvalidSegment,
		},
		{
			name: "physical row count differs from index",
			base: multiChunkSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[0].Rows = snapshot.Segments[0].Rows[:1]
			},
			want: ErrInvalidSegment,
		},
		{
			name: "live document spans segments",
			base: multiSegmentSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[1].Rows[0].Chunk.DocID = snapshot.Segments[0].Rows[0].Chunk.DocID
			},
			want: ErrInvalidSegment,
		},
		{
			name: "duplicate live chunk across segments",
			base: multiSegmentSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[1].Rows[0].Chunk = snapshot.Segments[0].Rows[0].Chunk
			},
			want: ErrInvalidSegment,
		},
		{
			name: "non-contiguous document vector IDs",
			base: multiChunkSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[0].Rows[1].VectorID++
				snapshot.Revision.MaxAllocatedVectorID++
			},
			want: ErrInvalidSegment,
		},
		{
			name: "next segment watermark not above stored ID",
			base: multiSegmentSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Revision.NextSegmentID = snapshot.Segments[1].ID
			},
			want: ErrInternalState,
		},
		{
			name: "invalid stale row metadata",
			base: staleSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[0].Rows[0].Chunk.ID = ""
			},
			want: ErrInvalidSegment,
		},
		{
			name: "duplicate stale chunks within segment",
			base: staleSnapshot,

			mutate: func(snapshot *indexSnapshot) {
				snapshot.Segments[0].Rows[1].Chunk.ID = snapshot.Segments[0].Rows[0].Chunk.ID
			},
			want: ErrInvalidSegment,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			snapshot := cloneTestSnapshot(tt.base)
			tt.mutate(&snapshot)
			if _, err := restore(context.Background(), snapshot); !errors.Is(err, tt.want) {
				t.Fatalf("restore() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func cloneTestSnapshot(snapshot indexSnapshot) indexSnapshot {
	snapshot.Segments = slices.Clone(snapshot.Segments)
	for i := range snapshot.Segments {
		segment := &snapshot.Segments[i]
		segment.Rows = slices.Clone(segment.Rows)
		segment.LivenessWords = slices.Clone(segment.LivenessWords)
	}
	return snapshot
}

func newTestIndex(t *testing.T, writers ...storageWriter) Index {
	t.Helper()

	index, err := New(Config{
		Dimensions: 2,

		Build: hnsw.BuildConfig{MaxNeighbors: 2, EfConstruction: 4, Seed: 1},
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
	if len(writers) != 0 {
		index.state.persistence = writers[0]
	}
	return index
}

func testChunk(docID document.ID, chunkID ChunkID, values ...float32) ChunkEmbedding {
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

func addTestDocument(t *testing.T, index Index, docID document.ID, chunks ...ChunkEmbedding) {
	t.Helper()
	if err := index.AddDocument(context.Background(), docID, chunks); err != nil {
		t.Fatalf("Add(%q) error = %v", docID, err)
	}
}

func replaceTestDocument(t *testing.T, index Index, docID document.ID, chunks ...ChunkEmbedding) {
	t.Helper()
	if err := index.ReplaceDocument(context.Background(), docID, chunks); err != nil {
		t.Fatalf("Replace(%q) error = %v", docID, err)
	}
}

func mustCommit(t *testing.T, index Index) {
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

func assertNearestDocument(t *testing.T, index Index, query []float32, expected document.ID) {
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

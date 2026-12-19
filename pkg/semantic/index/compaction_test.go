package index

import (
	"context"
	"errors"
	"fmt"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"math"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

func TestCompactSelectedReusesUnselectedSegments(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	idx := compactionTestIndex(t, 10)
	if err := idx.DeleteDocument(ctx, "doc-04"); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, idx)
	before := idx.View()
	beforeLocations := idx.locations
	snapshot, err := idx.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Select by ID, but build and place the replacement in VectorID order.
	selected := []SegmentID{snapshot.Segments[4].ID, snapshot.Segments[3].ID}
	if _, err := idx.Compact(ctx, CompactOptions{SegmentIDs: selected}); err != nil {
		t.Fatal(err)
	}
	after, err := idx.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sameGraph := func(a, b SegmentSnapshot) bool { return a.Index == b.Index }
	if len(after.Segments) != 9 || !slices.EqualFunc(after.Segments[:3], snapshot.Segments[:3], sameGraph) ||
		!slices.EqualFunc(after.Segments[4:], snapshot.Segments[5:], sameGraph) {
		t.Fatal("compaction did not replace only the selected range")
	}
	if after.Revision.IndexVersion != snapshot.Revision.IndexVersion || after.Revision.MaxAllocatedVectorID != snapshot.Revision.MaxAllocatedVectorID ||
		after.Revision.NextSegmentID != snapshot.Revision.NextSegmentID+1 || after.Segments[3].ID != snapshot.Revision.NextSegmentID {
		t.Fatalf("unexpected metadata counters after compaction: %+v", after)
	}
	rows := after.Segments[3].Rows
	if len(rows) != 1 || rows[0] != snapshot.Segments[3].Rows[0] {
		t.Fatalf("replacement did not preserve the live row: %v", rows)
	}
	var got, want [2]float32
	if err := snapshot.Segments[3].Index.Vectors().(*vector.Float32Matrix).ReadInto(ctx, 0, want[:]); err != nil {
		t.Fatal(err)
	}
	if err := after.Segments[3].Index.Vectors().(*vector.Float32Matrix).ReadInto(ctx, 0, got[:]); err != nil {
		t.Fatal(err)
	}
	for i := range got {
		if math.Float32bits(got[i]) != math.Float32bits(want[i]) {
			t.Fatalf("component %d lost exact bits: %v vs %v", i, got, want)
		}
	}
	if loc := idx.locations[rows[0].VectorID]; loc != (vectorLocation{segment: after.Segments[3].ID}) {
		t.Fatalf("wrong replacement location: %+v", loc)
	}
	for id, location := range beforeLocations {
		if id != rows[0].VectorID && idx.locations[id] != location {
			t.Fatalf("untouched location %d changed", id)
		}
	}
	if len(before.segments) != 10 || before.segments[3].segment.index != snapshot.Segments[3].Index ||
		beforeLocations[rows[0].VectorID].segment != selected[1] {
		t.Fatal("old view or location table was mutated")
	}
	restored, err := Restore(ctx, after)
	if err != nil {
		t.Fatal(err)
	}
	assertNearestDocument(t, restored, []float32{3, 1}, "doc-03")
	if err := restored.DeleteDocument(ctx, "doc-03"); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, restored)
	if _, exists := restored.locations[rows[0].VectorID]; exists {
		t.Fatal("subsequent commit did not remove the relocated row")
	}

	// The replacement has a larger ID than the segments after it. Another
	// selection must therefore follow view order, not numeric segment IDs.
	if _, err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{after.Segments[4].ID, after.Segments[3].ID}}); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Compact(ctx, CompactOptions{}); err != nil {
		t.Fatal(err)
	}
	if stats := idx.Statistics(); stats.Segments != 1 || stats.PhysicalVectors != 9 || stats.LiveVectors != 9 {
		t.Fatalf("unexpected statistics after full compaction: %+v", stats)
	}
}

func TestCompactSelectionValidation(t *testing.T) {
	t.Parallel()
	idx := compactionTestIndex(t, 3)
	ctx := t.Context()
	base := idx.View()
	for _, tt := range []struct {
		name string
		ids  []SegmentID
		want error
	}{
		{name: "empty", ids: []SegmentID{}},
		{name: "healthy singleton", ids: []SegmentID{1}},
		{name: "unknown", ids: []SegmentID{99}, want: ErrInvalidSegment},
		{name: "duplicate", ids: []SegmentID{1, 1}, want: ErrInvalidSegment},
		{name: "nonadjacent", ids: []SegmentID{1, 3}, want: ErrInvalidSegment},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := idx.Compact(ctx, CompactOptions{SegmentIDs: tt.ids}); !errors.Is(err, tt.want) || idx.View() != base {
				t.Fatalf("compact(%v) = %v, want %v and unchanged view", tt.ids, err, tt.want)
			}
		})
	}
	if _, err := idx.Compact(ctx, CompactOptions{Policy: &CompactionPolicy{}, SegmentIDs: []SegmentID{}}); !errors.Is(err, ErrInvalidConfig) || idx.View() != base {
		t.Fatalf("mixed manual and policy options = %v, want invalid config and unchanged view", err)
	}
	plan, err := planCompaction(ctx, base, []SegmentID{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{1, 2}}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := compactView(ctx, idx.View(), idx.locations, plan, idx.nextSegmentID, idx.config.hnswConfig()); !errors.Is(err, ErrInternalState) {
		t.Fatalf("executor accepted stale plan: %v", err)
	}
	addTestDocument(t, idx, "pending", testChunk("pending", "chunk", 10, 1))
	if _, err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{3}}); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("compact with pending mutations = %v", err)
	}
}

func TestCompactAllStaleSelectionDoesNotConsumeID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	idx := compactionTestIndex(t, 3)
	for _, id := range []document.ID{"doc-00", "doc-01"} {
		if err := idx.DeleteDocument(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	mustCommit(t, idx)
	base := idx.View()
	snapshot, err := idx.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Revision.NextSegmentID = SegmentID(math.MaxUint64)
	idx, err = Restore(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Compact(ctx, CompactOptions{}); !errors.Is(err, ErrSegmentIDExhausted) {
		t.Fatalf("full compact at ID exhaustion = %v", err)
	}
	if _, err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{1, 2}}); err != nil {
		t.Fatal(err)
	}
	if idx.nextSegmentID != snapshot.Revision.NextSegmentID || len(idx.View().segments) != 1 ||
		idx.View().segments[0].segment.index != base.segments[2].segment.index || len(idx.locations) != 1 {
		t.Fatal("all-stale selection allocated an ID or changed the unselected segment")
	}
}

func TestCompactCancellationBeforePublication(t *testing.T) {
	t.Parallel()
	idx := compactionTestIndex(t, 3)
	base, nextID := idx.View(), idx.nextSegmentID
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{1, 2}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled compaction = %v", err)
	}
	plan, err := planCompaction(t.Context(), base, []SegmentID{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := materializeLiveRows(ctx, plan, nextID, idx.config.hnswConfig()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled materialization = %v", err)
	}
	if idx.View() != base || idx.nextSegmentID != nextID {
		t.Fatal("canceled compaction changed the published view or consumed an ID")
	}
}

func TestCompactSaveRejectionAndCancellation(t *testing.T) {
	t.Parallel()
	store := &testPersistence{}
	idx := compactionTestIndex(t, 3, WithPersistence(store))
	base, nextID := idx.View(), idx.nextSegmentID
	ids := []SegmentID{1, 2}
	want := errors.New("reject prepared compaction")
	options := CompactOptions{SegmentIDs: ids}
	store.save = func(Snapshot) error { return want }
	if result, err := idx.Compact(t.Context(), options); !errors.Is(err, want) || result.Changed || idx.View() != base || idx.nextSegmentID != nextID {
		t.Fatalf("failed callback published compaction: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	store.save = func(snapshot Snapshot) error {
		if idx.View() != base || len(snapshot.Segments) != 2 || snapshot.Revision.NextSegmentID != nextID+1 {
			t.Fatal("callback did not see the prepared candidate with the old view still active")
		}
		assertNearestDocument(t, idx, []float32{0, 1}, "doc-00")
		cancel()
		return nil // An accepted candidate must publish even on cancellation.
	}
	if _, err := idx.Compact(ctx, options); err != nil || idx.View() == base || idx.nextSegmentID != nextID+1 {
		t.Fatalf("accepted callback did not publish compaction: %v", err)
	}
}

func compactionTestIndex(t *testing.T, segments int, opts ...Option) *Index {
	t.Helper()
	config := newTestIndex(t).Config()
	config.Operational.Capacity.MaxSegments = max(segments, 3)
	idx, err := New(config, opts...)
	if err != nil {
		t.Fatal(err)
	}
	for i := range segments {
		id := document.ID(fmt.Sprintf("doc-%02d", i))
		addTestDocument(t, idx, id, testChunk(id, "chunk", float32(i), 1))
		mustCommit(t, idx)
	}
	return idx
}

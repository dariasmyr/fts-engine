package index

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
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
	metadata, graphs, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Select by ID, but build and place the replacement in VectorID order.
	selected := []SegmentID{metadata.Segments[4].ID, metadata.Segments[3].ID}
	if err := idx.Compact(ctx, CompactOptions{SegmentIDs: selected}); err != nil {
		t.Fatal(err)
	}
	after, updated, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(updated) != 9 || !slices.Equal(updated[:3], graphs[:3]) || !slices.Equal(updated[4:], graphs[5:]) {
		t.Fatal("compaction did not replace only the selected range")
	}
	if after.IndexVersion != metadata.IndexVersion || after.MaxAllocatedVectorID != metadata.MaxAllocatedVectorID ||
		after.NextSegmentID != metadata.NextSegmentID+1 || after.Segments[3].ID != metadata.NextSegmentID {
		t.Fatalf("unexpected metadata counters after compaction: %+v", after)
	}
	rows := after.Segments[3].Rows
	if len(rows) != 1 || rows[0] != metadata.Segments[3].Rows[0] {
		t.Fatalf("replacement did not preserve the live row: %v", rows)
	}
	var got, want [2]float32
	if err := graphs[3].Matrix().ReadInto(ctx, 0, want[:]); err != nil {
		t.Fatal(err)
	}
	if err := updated[3].Matrix().ReadInto(ctx, 0, got[:]); err != nil {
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
	if len(before.segments) != 10 || before.segments[3].segment.index != graphs[3] ||
		beforeLocations[rows[0].VectorID].segment != selected[1] {
		t.Fatal("old view or location table was mutated")
	}
	restored, err := Restore(ctx, after, updated)
	if err != nil {
		t.Fatal(err)
	}
	assertNearestDocument(t, restored, []float32{3, 0}, "doc-03")
	if err := restored.DeleteDocument(ctx, "doc-03"); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, restored)
	if _, exists := restored.locations[rows[0].VectorID]; exists {
		t.Fatal("subsequent commit did not remove the relocated row")
	}

	// The replacement has a larger ID than the segments after it. Another
	// selection must therefore follow view order, not numeric segment IDs.
	if err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{after.Segments[4].ID, after.Segments[3].ID}}); err != nil {
		t.Fatal(err)
	}
	if err := idx.Compact(ctx); err != nil {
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
			if err := idx.Compact(ctx, CompactOptions{SegmentIDs: tt.ids}); !errors.Is(err, tt.want) || idx.View() != base {
				t.Fatalf("compact(%v) = %v, want %v and unchanged view", tt.ids, err, tt.want)
			}
		})
	}
	if err := idx.Compact(ctx, CompactOptions{}, CompactOptions{}); !errors.Is(err, ErrInvalidConfig) || idx.View() != base {
		t.Fatalf("multiple options = %v, want invalid config and unchanged view", err)
	}
	plan, err := planCompaction(ctx, base, []SegmentID{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{1, 2}}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := compactView(ctx, idx.View(), idx.locations, plan, idx.nextSegmentID, idx.config.hnswConfig()); !errors.Is(err, ErrInternalState) {
		t.Fatalf("executor accepted stale plan: %v", err)
	}
	addTestDocument(t, idx, "pending", testChunk("pending", "chunk", 10, 0))
	if err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{3}}); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("compact with pending mutations = %v", err)
	}
}

func TestCompactAllStaleSelectionDoesNotConsumeID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	idx := compactionTestIndex(t, 3)
	for _, id := range []fts.DocID{"doc-00", "doc-01"} {
		if err := idx.DeleteDocument(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	mustCommit(t, idx)
	base := idx.View()
	metadata, graphs, err := idx.CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	metadata.NextSegmentID = SegmentID(math.MaxUint64)
	idx, err = Restore(ctx, metadata, graphs)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.Compact(ctx); !errors.Is(err, ErrSegmentIDExhausted) {
		t.Fatalf("full compact at ID exhaustion = %v", err)
	}
	if err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{1, 2}}); err != nil {
		t.Fatal(err)
	}
	if idx.nextSegmentID != metadata.NextSegmentID || len(idx.View().segments) != 1 ||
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
	if err := idx.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{1, 2}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled compaction = %v", err)
	}
	plan, err := planCompaction(t.Context(), base, []SegmentID{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := materializeLiveRows(ctx, plan); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled materialization = %v", err)
	}
	if idx.View() != base || idx.nextSegmentID != nextID {
		t.Fatal("canceled compaction changed the published view or consumed an ID")
	}
}

func TestCompactPublicationCallback(t *testing.T) {
	t.Parallel()
	idx := compactionTestIndex(t, 3)
	base, nextID := idx.View(), idx.nextSegmentID
	ids := []SegmentID{1, 2}
	want := errors.New("reject prepared compaction")
	options := CompactOptions{
		SegmentIDs:    ids,
		BeforePublish: func(IndexMetadata, []*hnsw.Index) error { return want },
	}
	if err := idx.Compact(t.Context(), options); !errors.Is(err, want) || idx.View() != base || idx.nextSegmentID != nextID {
		t.Fatalf("failed callback published compaction: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	options.BeforePublish = func(meta IndexMetadata, graphs []*hnsw.Index) error {
		if idx.View() != base || len(graphs) != 2 || meta.NextSegmentID != nextID+1 {
			t.Fatal("callback did not see the prepared candidate with the old view still active")
		}
		assertNearestDocument(t, idx, []float32{0, 0}, "doc-00")
		cancel()
		return nil // An accepted candidate must publish even on cancellation.
	}
	if err := idx.Compact(ctx, options); err != nil || idx.View() == base || idx.nextSegmentID != nextID+1 {
		t.Fatalf("accepted callback did not publish compaction: %v", err)
	}
}

func compactionTestIndex(t *testing.T, segments int) *Index {
	t.Helper()
	config := newTestIndex(t).Config()
	config.Operational.Capacity.MaxSegments = max(segments, 3)
	idx, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	for i := range segments {
		id := fts.DocID(fmt.Sprintf("doc-%02d", i))
		addTestDocument(t, idx, id, testChunk(id, "chunk", float32(i), float32(math.Copysign(0, -1))))
		mustCommit(t, idx)
	}
	return idx
}

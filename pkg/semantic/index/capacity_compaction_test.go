package index

import (
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

func TestCommitAtSegmentLimitPreservesOtherGraphs(t *testing.T) {
	store := &testPersistence{}
	i := compactionTestIndex(t, 16, store)
	ctx := t.Context()
	old := i.currentView()
	next := i.state.nextSegmentID
	addTestDocument(t, i, "new", testChunk("new", "a", 20, 1))
	i.state.nextSegmentID = math.MaxUint64 - 1 // enough for pending but not the replacement
	if err := i.Commit(ctx); !errors.Is(err, ErrSegmentIDExhausted) || i.currentView() != old || i.state.nextSegmentID != math.MaxUint64-1 {
		t.Fatalf("exhaustion: %v", err)
	}
	i.state.nextSegmentID = next
	if store.calls != 16 {
		t.Fatal("capacity failure attempted to save")
	}
	store.save = func(s indexSnapshot) error {
		if len(s.Segments) != 16 || s.Revision.NextSegmentID != next+2 || s.Segments[0].ID != next+1 || s.Segments[15].ID != next || i.currentView() != old {
			t.Fatal("wrong candidate topology or ID cursor")
		}
		for j := 1; j < 15; j++ {
			if s.Segments[j].Index.Identity() != old.segments[j+1].segment.index.Identity() {
				t.Fatalf("rebuilt unchanged graph %d", j)
			}
		}
		return nil
	}
	if err := i.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	assertNearestDocument(t, i, []float32{20, 1}, "new")
}

func TestCommitCombinedPressurePrefersStalePair(t *testing.T) {
	cfg := newTestIndex(t).Config()
	cfg.Operational.Capacity.MaxSegments = 3
	cfg.Operational.Capacity.MaxStaleVectors = 1
	i, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for j, width := range []int{1, 1, 6} {
		for n := range width {
			id := document.ID(fmt.Sprintf("%d/%d", j, n))
			addTestDocument(t, i, id, testChunk(id, "a", float32(j), float32(n+1)))
		}
		mustCommit(t, i)
	}
	for n := range 2 {
		if err := i.DeleteDocument(ctx, document.ID(fmt.Sprintf("2/%d", n))); err != nil {
			t.Fatal(err)
		}
	}
	addTestDocument(t, i, "new", testChunk("new", "a", 7, 1))
	base := i.currentView()
	mustCommit(t, i)
	if got := i.Statistics(); got.Segments != 3 || got.StaleVectors != 0 || got.LiveVectors != 7 || i.View().segments[0].segment != base.segments[0].segment {
		t.Fatalf("combined pressure: %+v", got)
	}
}

func TestCommitStalePressurePassLimit(t *testing.T) {
	for _, tc := range []struct{ count, wantSegments, wantIDs int }{{3, 3, 2}, {4, 1, 3}} {
		t.Run(fmt.Sprint(tc.count), func(t *testing.T) {
			cfg := newTestIndex(t).Config()
			cfg.Operational.Capacity.MaxStaleVectors = 1
			i, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			for j := range tc.count {
				for n := range 2 {
					id := document.ID(fmt.Sprintf("%d/%d", j, n))
					addTestDocument(t, i, id, testChunk(id, "a", float32(j), float32(n+1)))
				}
				mustCommit(t, i)
			}
			next := i.state.nextSegmentID
			for j := range tc.count {
				if err := i.DeleteDocument(ctx, document.ID(fmt.Sprintf("%d/0", j))); err != nil {
					t.Fatal(err)
				}
			}
			mustCommit(t, i)
			if s := i.Statistics(); s.Segments != tc.wantSegments || s.StaleVectors > 1 || s.LiveVectors != tc.count || i.state.nextSegmentID != next+SegmentID(tc.wantIDs) {
				t.Fatalf("stats=%+v next=%d", s, i.state.nextSegmentID)
			}
		})
	}
}

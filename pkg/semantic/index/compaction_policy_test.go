package index

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

func TestCleanupSelection(t *testing.T) {
	i := newTestIndex(t)
	ctx := t.Context()
	// A has 9 live/5 stale rows; B has 1 live/4 stale rows.
	for segment, count := range []int{14, 5} {
		for n := range count {
			id := document.ID(fmt.Sprintf("%d/%d", segment, n))
			addTestDocument(t, i, id, testChunk(id, "a", float32(n), 0))
		}
		mustCommit(t, i)
	}
	for segment, count := range []int{5, 4} {
		for n := range count {
			if err := i.DeleteDocument(ctx, document.ID(fmt.Sprintf("%d/%d", segment, n))); err != nil {
				t.Fatal(err)
			}
		}
	}
	mustCommit(t, i)
	p := CompactionPolicy{StaleRowThreshold: 4}
	sel, err := i.SelectCompaction(ctx, p)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("selected %v live=%d stale=%d", sel.SegmentIDs, sel.LiveRows, sel.StaleRows)
	if !slices.Equal(sel.SegmentIDs, []SegmentID{2}) || sel.LiveRows != 1 || sel.StaleRows != 4 {
		t.Fatal(sel)
	}
	for _, tc := range []struct {
		name           string
		cap, threshold int
		ids            []SegmentID
	}{
		{"blocked pair picks most efficient cleanup", 9, 4, []SegmentID{2}},
		{"cleanup exactly at cap", 1, 4, []SegmentID{2}},
		{"eligible stale segment also too large", 8, 5, nil},
		{"neither segment stale enough", 9, 6, nil},
		{"pair exactly at cap wins", 10, 4, []SegmentID{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := i.SelectCompaction(ctx, CompactionPolicy{MergeSegmentThreshold: 2, MaxRebuildRows: tc.cap, StaleRowThreshold: tc.threshold})
			if err != nil || !slices.Equal(got.SegmentIDs, tc.ids) {
				t.Fatalf("got %+v, %v; want %v", got, err, tc.ids)
			}
		})
	}
	p.MergeSegmentThreshold, p.MaxRebuildRows = 2, 10
	pair, err := i.Compact(ctx, CompactOptions{Policy: &p})
	if err != nil || !slices.Equal(pair.SegmentIDs, []SegmentID{1, 2}) || pair.LiveRows != 10 || pair.StaleRows != 9 {
		t.Fatalf("merge: %+v, %v", pair, err)
	}
}

func TestCleanupEfficiencyComparison(t *testing.T) {
	for _, tt := range []struct{ a, b, c, d, want int }{
		{10000, 90000, 9500, 500, -1}, {math.MaxInt - 1, math.MaxInt, math.MaxInt - 2, math.MaxInt - 1, 1}, {2, 4, 1, 2, 0},
	} {
		if got := compareCleanupEfficiency(tt.a, tt.b, tt.c, tt.d); got != tt.want {
			t.Fatalf("%+v: got %d", tt, got)
		}
	}
}

func TestPolicyRemovesLastFullyStaleSegment(t *testing.T) {
	i := compactionTestIndex(t, 1)
	ctx := t.Context()
	if err := i.DeleteDocument(ctx, "doc-00"); err != nil {
		t.Fatal(err)
	}
	mustCommit(t, i)
	nextID := i.nextSegmentID
	p := CompactionPolicy{MergeSegmentThreshold: 2, StaleRowThreshold: 1, MaxRebuildRows: 1}
	s, err := i.Compact(ctx, CompactOptions{Policy: &p})
	if err != nil || !slices.Equal(s.SegmentIDs, []SegmentID{1}) || s.LiveRows != 0 || s.StaleRows != 1 || i.Statistics().Segments != 0 || i.nextSegmentID != nextID {
		t.Fatalf("selection %+v, stats %+v, next ID %d: %v", s, i.Statistics(), i.nextSegmentID, err)
	}
}

func TestPolicyPublication(t *testing.T) {
	i := compactionTestIndex(t, 3)
	ctx := t.Context()
	old := i.View()
	injected := errors.New("reject")
	cb := func(Snapshot) error { return injected }
	for _, p := range []CompactionPolicy{{MergeSegmentThreshold: 1}, {MergeSegmentThreshold: -1}, {StaleRowThreshold: -1}, {MaxRebuildRows: -1}} {
		if _, err := i.Compact(ctx, CompactOptions{Policy: &p, BeforePublish: cb}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatal(err)
		}
	}
	for _, p := range []CompactionPolicy{{}, {MergeSegmentThreshold: 4}} {
		sel, err := i.Compact(ctx, CompactOptions{Policy: &p, BeforePublish: cb})
		if err != nil || sel.SegmentIDs == nil || len(sel.SegmentIDs) != 0 {
			t.Fatalf("unexpected callback or selection: %+v %v", sel, err)
		}
	}
	if _, err := i.Compact(ctx, CompactOptions{SegmentIDs: []SegmentID{}, BeforePublish: cb}); !errors.Is(err, injected) {
		t.Fatalf("manual no-op: %v", err)
	}
	p := CompactionPolicy{MergeSegmentThreshold: 2}
	if _, err := i.Compact(ctx, CompactOptions{Policy: &p, BeforePublish: cb}); !errors.Is(err, injected) || i.View() != old {
		t.Fatalf("rejected policy changed view: %v", err)
	}
	// First two rows merge into ID 4. The next pair is [4,3] in VectorID order.
	for _, want := range [][]SegmentID{{1, 2}, {4, 3}} {
		r, err := i.Compact(ctx, CompactOptions{Policy: &p})
		if err != nil || !slices.Equal(r.SegmentIDs, want) {
			t.Fatalf("got %+v, %v; want %v", r, err, want)
		}
		for n := range 3 {
			assertNearestDocument(t, i, []float32{float32(n), 0}, document.ID(fmt.Sprintf("doc-%02d", n)))
		}
	}
}

func TestCompactionPolicyOnCommittedState(t *testing.T) {
	idx := compactionTestIndex(t, 3)
	ctx := t.Context()
	base := idx.View()
	for _, p := range []CompactionPolicy{{}, {MergeSegmentThreshold: 4}, {MergeSegmentThreshold: 3, MaxRebuildRows: 1}} {
		r, err := idx.Compact(ctx, CompactOptions{Policy: &p})
		if err != nil || r.SegmentIDs == nil || len(r.SegmentIDs) != 0 || idx.View() != base {
			t.Fatalf("unexpected maintenance: %+v %v", r, err)
		}
	}
	p := CompactionPolicy{MergeSegmentThreshold: 3, MaxRebuildRows: 2}
	r, err := idx.SelectCompaction(ctx, p)
	if err != nil || !slices.Equal(r.SegmentIDs, []SegmentID{1, 2}) || r.LiveRows != 2 || idx.View() != base {
		t.Fatalf("unexpected preview: %+v %v", r, err)
	}
	if err := idx.DeleteDocument(ctx, "doc-02"); err != nil {
		t.Fatal(err)
	}
	if _, err = idx.Compact(ctx, CompactOptions{Policy: &p}); !errors.Is(err, ErrPendingMutations) {
		t.Fatal(err)
	}
	mustCommit(t, idx)
	r, err = idx.Compact(ctx, CompactOptions{Policy: &p})
	if err != nil || !slices.Equal(r.SegmentIDs, []SegmentID{3}) || r.LiveRows != 0 || r.StaleRows != 1 || idx.Statistics().Segments != 2 {
		t.Fatalf("unexpected removal: %+v %v", r, err)
	}
}

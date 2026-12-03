package index

import (
	"errors"
	"slices"
	"testing"
)

func TestCompactionPolicyOnCommittedState(t *testing.T) {
	idx := compactionTestIndex(t, 3)
	ctx := t.Context()
	base := idx.View()
	for _, p := range []CompactionPolicy{{}, {MergeAtSegments: 4}, {MergeAtSegments: 3, MaxRebuildRows: 1}} {
		r, err := idx.CompactIfNeeded(ctx, p)
		if err != nil || r.SegmentIDs == nil || len(r.SegmentIDs) != 0 || idx.View() != base {
			t.Fatalf("unexpected maintenance: %+v %v", r, err)
		}
	}
	p := CompactionPolicy{MergeAtSegments: 3, MaxRebuildRows: 2}
	r, err := idx.RecommendCompaction(ctx, p)
	if err != nil || !slices.Equal(r.SegmentIDs, []SegmentID{1, 2}) || r.LiveRows != 2 || idx.View() != base {
		t.Fatalf("unexpected preview: %+v %v", r, err)
	}
	if err := idx.DeleteDocument(ctx, "doc-02"); err != nil {
		t.Fatal(err)
	}
	if _, err = idx.CompactIfNeeded(ctx, p); !errors.Is(err, ErrPendingMutations) {
		t.Fatal(err)
	}
	mustCommit(t, idx)
	r, err = idx.CompactIfNeeded(ctx, p)
	if err != nil || !slices.Equal(r.SegmentIDs, []SegmentID{3}) || r.LiveRows != 0 || r.StaleRows != 1 || idx.Statistics().Segments != 2 {
		t.Fatalf("unexpected removal: %+v %v", r, err)
	}
}

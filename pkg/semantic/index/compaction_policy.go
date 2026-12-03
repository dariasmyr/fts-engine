package index

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// CompactionPolicy selects at most one segment to clean up or one adjacent pair
// to merge. RecommendCompaction and CompactIfNeeded evaluate it when called;
// Commit does not run it automatically. The zero policy selects nothing.
type CompactionPolicy struct {
	// MergeAtSegments is the minimum number of committed segments at which to
	// merge a pair. For example, 12 means that with 12 or more segments, the
	// policy prefers removing a fully stale segment, then merging the adjacent
	// pair with the fewest live rows. Set to 0 to disable or to at least 2.
	MergeAtSegments int
	// ReclaimAtStaleRows is the minimum number of stale rows in a single segment
	// to consider cleaning it up. Stale rows belong to deleted or replaced
	// documents. Cleanup rebuilds only the live rows; if none remain, it removes
	// the segment. Set to 0 to disable this threshold.
	ReclaimAtStaleRows int
	// MaxRebuildRows limits how many live rows may be rebuilt in one call,
	// counting both segments together for a merge. Candidates above this limit
	// are skipped. Set to 0 for no limit.
	MaxRebuildRows int
}

// CompactionRecommendation describes one contiguous range. When nothing is
// recommended SegmentIDs is empty and non-nil, safe to pass to Compact.
type CompactionRecommendation struct {
	SegmentIDs []SegmentID
	LiveRows   int
	StaleRows  int
}

// RecommendCompaction inspects counters in the committed view in O(segments).
// Pending mutations do not affect the recommendation until Commit.
func (i *Index) RecommendCompaction(ctx context.Context, policy CompactionPolicy) (CompactionRecommendation, error) {
	view, err := i.viewForRead(ctx)
	if err != nil {
		return CompactionRecommendation{}, err
	}
	return view.recommend(ctx, policy)
}

func (v *IndexView) recommend(ctx context.Context, p CompactionPolicy) (CompactionRecommendation, error) {
	if p.MergeAtSegments < 0 || p.MergeAtSegments == 1 || p.ReclaimAtStaleRows < 0 || p.MaxRebuildRows < 0 {
		return CompactionRecommendation{}, ErrInvalidConfig
	}
	best := CompactionRecommendation{SegmentIDs: []SegmentID{}}
	merge := p.MergeAtSegments > 0 && len(v.segments) >= p.MergeAtSegments
	if !merge && p.ReclaimAtStaleRows == 0 {
		return best, nil
	}
	start, width, rank := -1, 0, 0
	consider := func(pos, n, priority, live, stale int) {
		if p.MaxRebuildRows > 0 && live > p.MaxRebuildRows {
			return
		}
		if priority < rank {
			return
		}
		if priority == rank {
			// Cheapest pair under segment pressure; most reclaimed rows for cleanup.
			if priority == 2 {
				if live > best.LiveRows || live == best.LiveRows && stale <= best.StaleRows {
					return
				}
			} else if stale < best.StaleRows || stale == best.StaleRows && live >= best.LiveRows {
				return
			}
		}
		start, width, rank = pos, n, priority
		best.LiveRows, best.StaleRows = live, stale
	}
	prevLive, prevStale := 0, 0
	for j, s := range v.segments {
		if err := contextcheck.PeriodicError(ctx, j); err != nil {
			return CompactionRecommendation{}, err
		}
		live := s.liveness.AllowedOrdinalCount()
		stale := s.segment.len() - live
		reclaim := p.ReclaimAtStaleRows > 0 && stale >= p.ReclaimAtStaleRows
		switch {
		case live == 0 && (merge || reclaim):
			consider(j, 1, 3, live, stale)
		case reclaim:
			consider(j, 1, 1, live, stale)
		}
		if merge && j > 0 {
			consider(j-1, 2, 2, prevLive+live, prevStale+stale)
		}
		prevLive, prevStale = live, stale
	}
	if start >= 0 {
		best.SegmentIDs = make([]SegmentID, width)
		for j := range width {
			best.SegmentIDs[j] = v.segments[start+j].segment.id
		}
	}
	return best, nil
}

// CompactIfNeeded checks the triggers under the mutation gate and performs
// at most one in-memory compaction. Like Compact it rejects pending mutations.
func (i *Index) CompactIfNeeded(ctx context.Context, p CompactionPolicy) (CompactionRecommendation, error) {
	if ctx == nil {
		return CompactionRecommendation{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return CompactionRecommendation{}, err
	}
	if err := i.lockMutations(ctx); err != nil {
		return CompactionRecommendation{}, err
	}
	defer i.unlockMutations()
	v := i.View()
	if i.version != v.version {
		return CompactionRecommendation{}, ErrPendingMutations
	}
	r, err := v.recommend(ctx, p)
	if err != nil || len(r.SegmentIDs) == 0 {
		return r, err
	}
	if err := i.compactLocked(ctx, CompactOptions{SegmentIDs: r.SegmentIDs}); err != nil {
		return CompactionRecommendation{}, err
	}
	return r, nil
}

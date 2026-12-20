package index

import (
	"cmp"
	"context"
	"fmt"
	"math/bits"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// CompactionPolicy selects at most one segment to clean up or one adjacent pair
// to merge. SelectCompaction and Compact evaluate it when called;
// Commit does not run it automatically. The zero policy selects nothing.
type CompactionPolicy struct {
	// MergeSegmentThreshold is the minimum number of committed segments at which to
	// merge a pair. For example, 12 means that with 12 or more segments, the
	// policy prefers removing a fully stale segment, then merging the adjacent
	// pair with the fewest live rows. Set to 0 to disable or to at least 2.
	MergeSegmentThreshold int
	// StaleRowThreshold is the minimum number of stale rows in a single segment
	// to consider cleaning it up. Stale rows belong to deleted or replaced
	// documents. Cleanup rebuilds only the live rows; if none remain, it removes
	// the segment. If no adjacent pair fits MaxRebuildRows, an eligible single
	// segment can still be cleaned. Set to 0 to disable this threshold.
	StaleRowThreshold int
	// MaxRebuildRows limits how many live rows may be rebuilt in one call,
	// counting both segments together for a merge. Candidates above this limit
	// are skipped. This is a row limit, not a time or memory budget. Set to 0 for no limit.
	MaxRebuildRows int
}

// CompactionSelection describes one contiguous range. When nothing is
// recommended SegmentIDs is empty and non-nil, safe to pass to Compact.
type CompactionSelection struct {
	SegmentIDs []SegmentID
	LiveRows   int
	StaleRows  int
}

const (
	noMaintenance = iota
	cleanSegment
	mergePair
	removeStale
)

// SelectCompaction previews one maintenance pass on the current committed view.
// Pending changes are ignored. Compact selects again under the mutation gate.
func (i Index) SelectCompaction(ctx context.Context, policy CompactionPolicy) (CompactionSelection, error) {
	if i.state == nil {
		return CompactionSelection{}, fmt.Errorf("%w: uninitialized index", ErrInvalidConfig)
	}
	if ctx == nil {
		return CompactionSelection{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return CompactionSelection{}, err
	}
	plan, err := selectCompaction(ctx, i.currentView(), policy)
	if err != nil {
		return CompactionSelection{}, err
	}
	return plan.selection(), nil
}

func selectCompaction(ctx context.Context, view *IndexView, p CompactionPolicy) (compactionPlan, error) {
	switch {
	case p.MergeSegmentThreshold < 0 || p.MergeSegmentThreshold == 1:
		return compactionPlan{}, fmt.Errorf("%w: MergeSegmentThreshold=%d must be zero or at least 2", ErrInvalidConfig, p.MergeSegmentThreshold)
	case p.StaleRowThreshold < 0:
		return compactionPlan{}, fmt.Errorf("%w: StaleRowThreshold=%d must be non-negative", ErrInvalidConfig, p.StaleRowThreshold)
	case p.MaxRebuildRows < 0:
		return compactionPlan{}, fmt.Errorf("%w: MaxRebuildRows=%d must be non-negative", ErrInvalidConfig, p.MaxRebuildRows)
	}
	considerNeighboringSegmentPairs := p.MergeSegmentThreshold > 0 && len(view.segments) >= p.MergeSegmentThreshold
	return chooseRange(ctx, view, p, considerNeighboringSegmentPairs, false)
}

func chooseRange(ctx context.Context, view *IndexView, p CompactionPolicy, considerNeighboringSegmentPairs, preferStalePair bool) (compactionPlan, error) {
	best := compactionPlan{base: view}
	if !considerNeighboringSegmentPairs && p.StaleRowThreshold == 0 {
		return best, ctx.Err()
	}
	rank := noMaintenance
	consider := func(start, width, priority, live, stale int) {
		if priority < rank || p.MaxRebuildRows > 0 && live > p.MaxRebuildRows {
			return
		}
		if priority == rank {
			bestStale := best.totalVectors - best.liveVectors
			switch priority {
			case cleanSegment:
				ratio := compareCleanupEfficiency(stale, live, bestStale, best.liveVectors)
				if ratio < 0 || ratio == 0 && stale <= bestStale {
					return
				}
			case mergePair:
				if preferStalePair && (stale > 0) != (bestStale > 0) {
					if stale == 0 {
						return
					}
				} else if live > best.liveVectors || live == best.liveVectors && stale <= bestStale {
					return
				}
			case removeStale:
				if stale <= bestStale {
					return
				}
			}
		}
		best = compactionPlan{base: view, firstSegmentIndex: start, pastLastSegmentIndex: start + width, liveVectors: live, totalVectors: live + stale}
		rank = priority
	}
	allowCleanup := !considerNeighboringSegmentPairs || p.MaxRebuildRows > 0
	prevLive, prevStale := 0, 0
	for j, s := range view.segments {
		if err := contextcheck.PeriodicError(ctx, j); err != nil {
			return compactionPlan{}, err
		}
		live := s.liveness.AllowedOrdinalCount()
		stale := s.segment.len() - live
		reclaim := p.StaleRowThreshold > 0 && stale >= p.StaleRowThreshold
		if live == 0 && (considerNeighboringSegmentPairs || reclaim) {
			consider(j, 1, removeStale, 0, stale)
		} else if allowCleanup && reclaim {
			consider(j, 1, cleanSegment, live, stale)
		}
		if considerNeighboringSegmentPairs && j > 0 {
			consider(j-1, 2, mergePair, prevLive+live, prevStale+stale)
		}
		prevLive, prevStale = live, stale
	}
	return best, ctx.Err()
}

// Compare stale/live exactly. Fully stale segments are handled separately;
// the two positive denominators and row counters can span a machine word.
func compareCleanupEfficiency(stale, live, otherStale, otherLive int) int {
	hi, lo := bits.Mul64(uint64(stale), uint64(otherLive))
	otherHi, otherLo := bits.Mul64(uint64(otherStale), uint64(live))
	return cmp.Or(cmp.Compare(hi, otherHi), cmp.Compare(lo, otherLo))
}

package index

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

// BeforePublish is an optional callback for [Index.Commit] and [Index.Compact].
// The index passes it a [Snapshot] of the proposed new view while searches
// still use the old view. Return nil to publish the new view, or an error to
// keep the old one. A rejected commit leaves its pending changes available for retry.
//
// For example, an application can reject a commit that exceeds its segment budget:
//
//	err := idx.Commit(ctx, func(next index.Snapshot) error {
//		if len(next.Segments) > maxSegments {
//			return fmt.Errorf("segment budget exceeded: %d > %d", len(next.Segments), maxSegments)
//		}
//		return nil
//	})
//
// Snapshot metadata is detached; the underlying HNSW indexes are immutable.
// Mutations wait until the callback returns. It may search the same index,
// but must not mutate it or call Commit or Compact on it.
type BeforePublish func(Snapshot) error

type commitState struct {
	candidatePreconditions
	pending   pendingBatch
	locations locationTable
}

type candidatePreconditions struct {
	version              IndexVersion
	segmentID            SegmentID
	maxAllocatedVectorID VectorID
	base                 *IndexView
}

type stateCandidate struct {
	preconditions candidatePreconditions
	view          *IndexView
	locations     locationTable
	nextSegmentID SegmentID
	resetPending  bool
}

func staleRowCount(view *IndexView) int {
	stale := 0
	for _, view := range view.segments {
		stale += view.segment.len() - view.liveness.AllowedOrdinalCount()
	}
	return stale
}

// Intermediate views and IDs belong only to this commit candidate. At most
// two partial rebuilds run before the full fallback; soft caps do not apply.
func enforceCapacity(ctx context.Context, view *IndexView, locations locationTable, nextID SegmentID, limits CapacityLimits, config hnsw.Config) (*IndexView, locationTable, SegmentID, error) {
	for pass := 0; ; pass++ {
		stale := staleRowCount(view)
		segmentPressure := len(view.segments) > limits.MaxSegments
		stalePressure := stale > limits.MaxStaleVectors
		if !segmentPressure && !stalePressure {
			return view, locations, nextID, nil
		}
		var plan compactionPlan
		var err error
		if pass < 2 {
			plan, err = chooseRange(ctx, view, CompactionPolicy{StaleRowThreshold: 1}, segmentPressure, stalePressure)
			if err != nil {
				return nil, nil, 0, err
			}
		}
		if pass >= 2 || plan.noChange() {
			plan, err = planCompaction(ctx, view, nil)
			if err != nil {
				return nil, nil, 0, err
			}
		}
		oldCount := len(view.segments)
		view, locations, nextID, err = compactView(ctx, view, locations, plan, nextID, config)
		if err != nil {
			return nil, nil, 0, err
		}
		if !(segmentPressure && len(view.segments) < oldCount || stalePressure && plan.physical > plan.live) {
			return nil, nil, 0, ErrInternalState
		}
	}
}

func buildPendingSegment(
	ctx context.Context,
	segmentID SegmentID,
	pending []pendingVector,
	spec vector.Spec,
	config hnsw.Config,
) (*segment, error) {
	if len(pending) == 0 {
		return nil, nil
	}
	mutable, err := store.NewMutable(spec.Dimensions(), spec.Metric(), len(pending))
	if err != nil {
		return nil, err
	}
	rows := make([]VectorRow, len(pending))
	for n, item := range pending {
		if err := contextcheck.PeriodicError(ctx, n); err != nil {
			return nil, err
		}
		if err := mutable.AppendValue(item.vector); err != nil {
			return nil, err
		}
		rows[n] = item.row
	}
	store, err := mutable.Seal()
	if err != nil {
		return nil, err
	}
	return buildSegment(ctx, segmentID, spec, store, rows, config)
}

// buildCommittedView derives the next immutable view and location table from a
// committed base without mutating either published object.
func buildCommittedView(
	ctx context.Context,
	base *IndexView,
	locations locationTable,
	removedIDs []VectorID,
	pending *segment,
	version IndexVersion,
) (*IndexView, locationTable, error) {
	segments := append([]segmentView(nil), base.segments...)
	segmentIndexes := make(map[SegmentID]int, len(segments))
	for n, view := range segments {
		if view.segment == nil {
			return nil, nil, ErrInternalState
		}
		segmentIndexes[view.segment.id] = n
	}

	changesBySegment := make(map[SegmentID][]vector.Ordinal)
	for n, id := range removedIDs {
		if err := contextcheck.PeriodicError(ctx, n); err != nil {
			return nil, nil, err
		}
		location, ok := locations.get(id)
		if !ok {
			return nil, nil, ErrInternalState
		}
		if _, ok := segmentIndexes[location.segment]; !ok {
			return nil, nil, ErrInternalState
		}
		changesBySegment[location.segment] = append(changesBySegment[location.segment], location.ordinal)
	}

	for segmentID, removed := range changesBySegment {
		index := segmentIndexes[segmentID]
		liveness, err := segments[index].liveness.WithChanges(
			segments[index].liveness.TotalOrdinalCount(), nil, removed,
		)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: update segment liveness: %v", ErrInternalState, err)
		}
		segments[index].liveness = liveness
	}

	var addedLocations map[VectorID]vectorLocation
	if pending != nil {
		addedLocations = make(map[VectorID]vectorLocation, len(pending.rows))
		segments = append(segments, segmentView{
			segment:  pending,
			liveness: ordinalset.Full(uint32(pending.len())),
		})
		for ordinal, row := range pending.rows {
			addedLocations[row.VectorID] = vectorLocation{segment: pending.id, ordinal: vector.Ordinal(ordinal)}
		}
	}
	locations, err := locations.withChanges(ctx, removedIDs, addedLocations)
	if err != nil {
		return nil, nil, err
	}

	view, err := newIndexView(
		ctx,
		version,
		segments,
		base.spec,
		base.searchLimits,
		base.searchConfig,
	)
	if err != nil {
		return nil, nil, err
	}
	return view, locations, nil
}

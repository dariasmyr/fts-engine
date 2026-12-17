package index

import (
	"context"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

type commitState struct {
	candidatePreconditions
	pending   pendingBatch
	locations locationTable
}

// Commit publishes the pending batch in memory. An optional BeforePublish
// callback may establish an external
// commit point. If it returns an error, the previous view remains searchable
// and the batch stays pending for retry. Pass nil to commit without constructing a snapshot.
//
// After the callback returns nil, publication cannot be canceled or fail.
// Searches continue against the previous immutable view until publication.
func (i *Index) Commit(ctx context.Context, beforePublish BeforePublish) error {
	if err := i.acquireWriter(ctx); err != nil {
		return err
	}
	defer i.releaseWriter()

	candidate, err := i.prepareCommitCandidate(ctx)
	if err != nil {
		return err
	}
	return i.publishCandidate(ctx, candidate, beforePublish)
}

func (i *Index) prepareCommitCandidate(ctx context.Context) (stateCandidate, error) {
	state, err := i.captureCommitState(ctx)
	if err != nil {
		return stateCandidate{}, err
	}
	if state.version == state.base.version {
		return stateCandidate{
			preconditions: state.candidatePreconditions,
			view:          state.base,
			nextSegmentID: state.segmentID,
			locations:     state.locations,
			resetPending:  true,
		}, nil
	}
	if len(state.pending.additions) > 0 && state.segmentID == SegmentID(math.MaxUint64) {
		return stateCandidate{}, ErrSegmentIDExhausted
	}
	hnswConfig := i.config.hnswConfig()
	pendingSegment, err := buildPendingSegment(
		ctx,
		state.segmentID,
		state.pending.additions,
		i.spec,
		hnswConfig, i.config.Representation,
	)
	if err != nil {
		return stateCandidate{}, err
	}
	view, locations, err := buildCommittedView(
		ctx,
		state.base,
		state.locations,
		state.pending.removals,
		pendingSegment,
		state.version,
	)
	if err != nil {
		return stateCandidate{}, err
	}
	nextSegmentID := state.segmentID
	if pendingSegment != nil {
		nextSegmentID++
	}
	view, locations, nextSegmentID, err = enforceCapacity(ctx, view, locations, nextSegmentID, i.config.Operational.Capacity, hnswConfig)
	if err != nil {
		return stateCandidate{}, err
	}
	return stateCandidate{
		preconditions: state.candidatePreconditions,
		view:          view,
		locations:     locations,
		nextSegmentID: nextSegmentID,
		resetPending:  true,
	}, nil
}

func (i *Index) captureCommitState(ctx context.Context) (commitState, error) {
	if err := ctx.Err(); err != nil {
		return commitState{}, err
	}
	i.indexFieldsMu.RLock()
	defer i.indexFieldsMu.RUnlock()

	return commitState{
		candidatePreconditions: i.candidatePreconditionsLocked(),
		pending: pendingBatch{
			additions: append([]pendingVector(nil), i.pending.additions...),
			removals:  append([]VectorID(nil), i.pending.removals...),
		},
		locations: i.locations,
	}, nil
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
		if !(segmentPressure && len(view.segments) < oldCount || stalePressure && plan.totalVectors > plan.liveVectors) {
			return nil, nil, 0, ErrInternalState
		}
	}
}

func buildPendingSegment(
	ctx context.Context,
	segmentID SegmentID,
	pending []pendingVector,
	spec vector.Spec,
	config hnsw.Config, representation vector.Representation,
) (*segment, error) {
	if len(pending) == 0 {
		return nil, nil
	}
	rows := make([]VectorRow, len(pending))
	values := func(yield func(vector.Vector, error) bool) {
		for n, item := range pending {
			if err := contextcheck.PeriodicError(ctx, n); err != nil {
				yield(vector.Vector{}, err)
				return
			}
			if !yield(item.vector, nil) {
				return
			}
			rows[n] = item.row
		}
	}
	var matrix vector.Matrix
	var err error
	switch representation {
	case vector.Float32:
		matrix, err = vector.NewFloat32MatrixFromVectors(spec, len(rows), values)
	case vector.Int8:
		matrix, err = vector.NewInt8MatrixFromVectors(spec, len(rows), values)
	default:
		return nil, ErrInvalidConfig
	}
	if err != nil {
		return nil, err
	}
	return buildSegment(ctx, segmentID, spec, matrix, rows, config)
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

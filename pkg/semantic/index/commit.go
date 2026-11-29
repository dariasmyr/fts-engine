package index

import (
	"context"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

// Commit publishes the complete pending batch in memory as one new immutable
// HNSW segment plus liveness changes to older segments. It performs no
// persistence I/O. Expensive construction happens while holding the mutation
// gate but outside the short-lived state lock, so searches continue against the
// previous immutable view. Use semanticpersist.CommitAndSave when the same
// transition must also be durable.
func (i *Index) Commit(ctx context.Context) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := i.lockMutations(ctx); err != nil {
		return err
	}
	defer i.unlockMutations()
	candidate, err := i.prepareCommitCandidate(ctx)
	if err != nil {
		return err
	}
	if err := i.validateCandidate(candidate); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// State transition: the prepared view becomes searchable only after all
	// fallible construction and validation have completed.
	i.publishToMemory(candidate)
	return nil
}

// CommitWithExport prepares the complete pending batch and passes its metadata
// and matching immutable HNSW indexes to accept before making it searchable. The Index
// performs no persistence I/O itself; accept may establish an external commit
// point. The mutation gate is held through accept. If accept returns an error,
// the previous view remains searchable and the pending batch remains available
// for retry.
//
// Once accept returns nil, the in-memory publish is a non-failing state
// transition. Callers must therefore return nil only after any external commit
// point associated with the candidate state has completed. The callback may
// search the index but must not call mutation, Commit, or Compact methods on it.
func (i *Index) CommitWithExport(
	ctx context.Context,
	accept func(IndexMetadata, []*hnsw.Index) error,
) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if accept == nil {
		return ErrInvalidConfig
	}
	if err := i.lockMutations(ctx); err != nil {
		return err
	}
	defer i.unlockMutations()

	candidate, err := i.prepareCommitCandidate(ctx)
	if err != nil {
		return err
	}
	// Validation boundary: reject any mismatch between the prepared candidate
	// and the mutable state before invoking a callback with external side effects.
	if err := i.validateCandidate(candidate); err != nil {
		return err
	}
	metadata, indexes, err := i.exportCommitCandidate(ctx, candidate)
	if err != nil {
		return err
	}

	// Validation boundary: accept must complete the external commit point before
	// this method changes the searchable view.
	if err := accept(metadata, indexes); err != nil {
		return err
	}

	// State transition: after accept succeeds, the in-memory publish cannot be
	// canceled or fail without diverging from the externally committed state.
	i.publishToMemory(candidate)
	return nil
}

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
	preconditions    candidatePreconditions
	view             *IndexView
	locations        locationTable
	allocatedSegment bool
	resetPending     bool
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
		hnswConfig,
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
	allocatedSegment := pendingSegment != nil
	if exceedsLifecycleBounds(view, i.config.Operational.Capacity) {
		if view.liveCount > 0 && state.segmentID == SegmentID(math.MaxUint64) {
			return stateCandidate{}, ErrSegmentIDExhausted
		}
		view, locations, allocatedSegment, err = compactView(ctx, view, state.segmentID, hnswConfig)
		if err != nil {
			return stateCandidate{}, err
		}
	}
	return stateCandidate{
		preconditions:    state.candidatePreconditions,
		view:             view,
		locations:        locations,
		allocatedSegment: allocatedSegment,
		resetPending:     true,
	}, nil
}

func exceedsLifecycleBounds(
	view *IndexView,
	capacity CapacityLimits,
) bool {
	stale := 0
	for _, view := range view.segments {
		stale += view.segment.len() - view.liveness.AllowedOrdinalCount()
	}
	return stale > capacity.MaxStaleVectors || len(view.segments) > capacity.MaxSegments
}

func (i *Index) captureCommitState(ctx context.Context) (commitState, error) {
	if err := ctx.Err(); err != nil {
		return commitState{}, err
	}
	i.stateMu.RLock()
	defer i.stateMu.RUnlock()

	return commitState{
		candidatePreconditions: i.candidatePreconditionsLocked(),
		pending: pendingBatch{
			additions: append([]pendingVector(nil), i.pending.additions...),
			removals:  append([]VectorID(nil), i.pending.removals...),
		},
		locations: i.locations,
	}, nil
}

func (i *Index) exportCommitCandidate(
	ctx context.Context,
	candidate stateCandidate,
) (IndexMetadata, []*hnsw.Index, error) {
	preconditions := candidate.preconditions
	nextSegmentID := preconditions.segmentID
	if candidate.allocatedSegment {
		nextSegmentID++
	}
	return exportRevision(
		ctx,
		i.id,
		i.config,
		preconditions.version,
		preconditions.maxAllocatedVectorID,
		nextSegmentID,
		candidate.view,
	)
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
	builder, err := matrix.NewMatrixBuilder(spec.Dimensions(), spec.Metric(), len(pending))
	if err != nil {
		return nil, err
	}
	rows := make([]VectorRow, len(pending))
	for n, item := range pending {
		if err := contextcheck.PeriodicError(ctx, n); err != nil {
			return nil, err
		}
		if err := builder.AddValue(item.vector); err != nil {
			return nil, err
		}
		rows[n] = item.row
	}
	store, err := builder.Build()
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

// candidatePreconditionsLocked captures the mutable state that must still
// match when a prepared view is published. The caller must hold stateMu.
func (i *Index) candidatePreconditionsLocked() candidatePreconditions {
	return candidatePreconditions{
		version:              i.version,
		segmentID:            i.nextSegmentID,
		maxAllocatedVectorID: i.maxAllocatedVectorID,
		base:                 i.view,
	}
}

func (i *Index) validateCandidate(candidate stateCandidate) error {
	if candidate.view == nil || candidate.locations == nil || len(candidate.locations) != candidate.view.liveCount {
		return ErrInternalState
	}
	i.stateMu.RLock()
	defer i.stateMu.RUnlock()
	if candidate.preconditions.version != i.version ||
		candidate.preconditions.segmentID != i.nextSegmentID ||
		candidate.preconditions.maxAllocatedVectorID != i.maxAllocatedVectorID ||
		candidate.preconditions.base != i.view {
		return ErrInternalState
	}
	return nil
}

// publishToMemory is non-failing after validation while the caller continues
// to hold the mutation gate.
func (i *Index) publishToMemory(candidate stateCandidate) {
	i.stateMu.Lock()
	defer i.stateMu.Unlock()
	i.view = candidate.view
	i.locations = candidate.locations
	if candidate.resetPending {
		i.pending.reset()
	}
	if candidate.allocatedSegment {
		i.nextSegmentID++
	}
}

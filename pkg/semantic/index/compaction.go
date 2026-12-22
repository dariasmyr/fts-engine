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

// CompactOptions selects segments for compaction.
type CompactOptions struct {
	// SegmentIDs selects adjacent segments in VectorID order. IDs must be unique
	// but may be supplied in any order. Nil selects all segments; a non-nil
	// empty slice selects none. Do not mutate the slice during Compact.
	SegmentIDs []SegmentID
	// Policy selects a range instead of SegmentIDs. A non-nil policy and a
	// non-nil SegmentIDs slice are mutually exclusive.
	Policy *CompactionPolicy
}

// CompactionResult distinguishes selection from an applied physical change.
// Changed can be true alongside ErrIndeterminate.
type CompactionResult struct {
	Selection CompactionSelection
	Changed   bool
}

// A replacement occupies one contiguous range in view order (VectorID order,
// not SegmentID order). Merging across an unselected segment could interleave
// its VectorIDs with the replacement and violate the persisted row ordering.
type compactionPlan struct {
	base                                    *IndexView
	firstSegmentIndex, pastLastSegmentIndex int
	liveVectors, totalVectors               int
}

func (p compactionPlan) selection() CompactionSelection {
	ids := make([]SegmentID, p.pastLastSegmentIndex-p.firstSegmentIndex)
	for j := range ids {
		ids[j] = p.base.segments[p.firstSegmentIndex+j].segment.id
	}
	return CompactionSelection{SegmentIDs: ids, LiveRows: p.liveVectors, StaleRows: p.totalVectors - p.liveVectors}
}

func (p compactionPlan) noChange() bool {
	// if no segments are selected, we don't need to compact anything
	// if 1 segment is selected and all rows are live, the compaction is also not needed
	return p.pastLastSegmentIndex-p.firstSegmentIndex <= 1 && p.liveVectors == p.totalVectors
}

// Compact combines the live vectors from the selected segments into one segment.
// If none of their vectors are live, it removes those segments instead.
// An unchanged selection skips Save. Pending mutations must be committed first.
func (i Index) Compact(ctx context.Context, opts CompactOptions) (CompactionResult, error) {
	if err := i.acquireWriter(ctx); err != nil {
		return CompactionResult{}, err
	}
	defer i.releaseWriter()
	plan, err := i.planCommittedCompaction(ctx, opts)
	if err != nil {
		return CompactionResult{}, err
	}
	if opts.Policy != nil && plan.firstSegmentIndex == plan.pastLastSegmentIndex {
		return CompactionResult{Selection: CompactionSelection{SegmentIDs: []SegmentID{}}}, nil
	}
	result := CompactionResult{Selection: plan.selection()}
	if plan.noChange() {
		return result, nil
	}
	candidate, err := i.prepareCompactCandidate(ctx, plan)
	if err != nil {
		return result, err
	}
	err = i.applyCandidate(ctx, candidate)
	result.Changed = i.state.view != plan.base
	return result, err
}

// The caller holds the mutation gate from planning through publication.
func (i Index) planCommittedCompaction(ctx context.Context, opts CompactOptions) (compactionPlan, error) {
	if opts.Policy != nil && opts.SegmentIDs != nil {
		return compactionPlan{}, fmt.Errorf("%w: specify either Policy or SegmentIDs, not both", ErrInvalidConfig)
	}
	if i.hasPendingChanges() {
		return compactionPlan{}, ErrPendingMutations
	}
	view := i.currentView()
	if opts.Policy != nil {
		return selectCompaction(ctx, view, *opts.Policy)
	}
	return planCompaction(ctx, view, opts.SegmentIDs)
}

func (i Index) prepareCompactCandidate(ctx context.Context, plan compactionPlan) (stateCandidate, error) {
	i.state.indexFieldsMu.RLock()
	preconditions := i.candidatePreconditionsLocked()
	locations := i.state.locations
	i.state.indexFieldsMu.RUnlock()
	view := preconditions.base
	compactedView, locations, nextSegmentID, err := compactView(
		ctx, view, locations, plan, preconditions.segmentID, i.state.config.hnswConfig(),
	)
	if err != nil {
		return stateCandidate{}, err
	}

	if err := ctx.Err(); err != nil {
		return stateCandidate{}, err
	}
	return stateCandidate{
		preconditions: preconditions,
		view:          compactedView,
		locations:     locations,
		nextSegmentID: nextSegmentID,
	}, nil
}

func planCompaction(ctx context.Context, view *IndexView, ids []SegmentID) (compactionPlan, error) {
	if err := ctx.Err(); err != nil {
		return compactionPlan{}, err
	}
	plan := compactionPlan{base: view, pastLastSegmentIndex: len(view.segments)}
	if ids != nil {
		if len(ids) == 0 {
			return compactionPlan{base: view}, nil
		}
		if len(ids) > len(view.segments) {
			return compactionPlan{}, fmt.Errorf("%w: selected %d segments, view contains %d", ErrInvalidSegment, len(ids), len(view.segments))
		}
		wanted := make(map[SegmentID]struct{}, len(ids))
		for i, id := range ids {
			if err := contextcheck.PeriodicError(ctx, i); err != nil {
				return compactionPlan{}, err
			}
			if _, ok := wanted[id]; ok || id == 0 {
				return compactionPlan{}, fmt.Errorf("%w: duplicate or zero segment ID %d", ErrInvalidSegment, id)
			}
			wanted[id] = struct{}{}
		}
		plan.firstSegmentIndex, plan.pastLastSegmentIndex = len(view.segments), 0
		for i, item := range view.segments {
			if err := contextcheck.PeriodicError(ctx, i); err != nil {
				return compactionPlan{}, err
			}
			if _, ok := wanted[item.segment.id]; ok {
				plan.firstSegmentIndex, plan.pastLastSegmentIndex = min(plan.firstSegmentIndex, i), i+1
				delete(wanted, item.segment.id)
			}
		}
		if len(wanted) != 0 || plan.pastLastSegmentIndex-plan.firstSegmentIndex != len(ids) {
			return compactionPlan{}, fmt.Errorf("%w: selection must name adjacent segments in the current view", ErrInvalidSegment)
		}
	}
	for i, item := range view.segments[plan.firstSegmentIndex:plan.pastLastSegmentIndex] {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return compactionPlan{}, err
		}
		physical := item.segment.len()
		live := item.liveness.AllowedOrdinalCount()
		if live < 0 || live > physical || physical > math.MaxInt-plan.totalVectors {
			return compactionPlan{}, ErrInternalState
		}
		plan.totalVectors += physical
		plan.liveVectors += live // bounded by the checked physical total
	}
	return plan, ctx.Err()
}

func compactView(
	ctx context.Context,
	view *IndexView,
	locations locationTable,
	plan compactionPlan,
	segmentID SegmentID,
	config hnsw.Config,
) (*IndexView, locationTable, SegmentID, error) {
	if plan.base != view || plan.firstSegmentIndex < 0 || plan.pastLastSegmentIndex < plan.firstSegmentIndex || plan.pastLastSegmentIndex > len(view.segments) {
		return nil, nil, 0, ErrInternalState
	}
	if plan.noChange() {
		return view, locations, segmentID, ctx.Err()
	}
	if plan.liveVectors > 0 && segmentID == SegmentID(math.MaxUint64) {
		return nil, nil, 0, ErrSegmentIDExhausted
	}
	var compacted *segment
	if plan.liveVectors > 0 {
		var err error
		compacted, err = materializeLiveRows(ctx, plan, segmentID, config)
		if err != nil {
			return nil, nil, 0, err
		}
	}

	full := plan.firstSegmentIndex == 0 && plan.pastLastSegmentIndex == len(view.segments)
	if full {
		locations = make(locationTable, plan.liveVectors)
	} else if compacted != nil {
		var err error
		locations, err = locations.withReplacement(ctx, compacted)
		if err != nil {
			return nil, nil, 0, err
		}
	}
	if full && compacted != nil {
		for ordinal, row := range compacted.rows {
			if err := contextcheck.PeriodicError(ctx, ordinal); err != nil {
				return nil, nil, 0, err
			}
			if err := locations.set(row.VectorID, vectorLocation{segment: segmentID, ordinal: vector.Ordinal(ordinal)}); err != nil {
				return nil, nil, 0, err
			}
		}
	}

	count := len(view.segments) - (plan.pastLastSegmentIndex - plan.firstSegmentIndex)
	if compacted != nil {
		count++
	}
	segments := make([]segmentView, 0, count)
	segments = append(segments, view.segments[:plan.firstSegmentIndex]...)
	if compacted != nil {
		segments = append(segments, segmentView{
			segment:  compacted,
			liveness: ordinalset.Full(uint32(compacted.len())),
		})
	}
	segments = append(segments, view.segments[plan.pastLastSegmentIndex:]...)
	compactedView, err := newIndexView(
		ctx,
		view.version,
		segments,
		view.spec,
		view.searchLimits,
		view.searchConfig,
	)
	if err != nil {
		return nil, nil, 0, err
	}
	if compacted != nil {
		segmentID++
	}
	return compactedView, locations, segmentID, nil
}

func materializeLiveRows(ctx context.Context, plan compactionPlan, id SegmentID, config hnsw.Config) (*segment, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	selected := plan.base.segments[plan.firstSegmentIndex:plan.pastLastSegmentIndex]
	if len(selected) == 0 {
		return nil, ErrInvalidSegment
	}
	var rep vector.Representation
	switch selected[0].segment.index.Vectors().(type) {
	case *vector.Int8Matrix:
		rep = vector.Int8
	case *vector.Float32Matrix:
		rep = vector.Float32
	default:
		return nil, ErrInvalidSegment
	}
	rows := make([]vectorRow, 0, plan.liveVectors)
	matrix, err := vector.CopyRows(plan.base.spec, plan.liveVectors, rep, func(yield func(vector.RowRef, error) bool) {
		for _, item := range selected {
			source := item.segment.index.Vectors()
			for n, row := range item.segment.rows {
				if err := contextcheck.PeriodicError(ctx, n); err != nil {
					yield(vector.RowRef{}, err)
					return
				}
				ord := vector.Ordinal(n)
				if !item.liveness.Allows(ord) {
					continue
				}
				if !yield(vector.RowRef{Matrix: source, Ordinal: ord}, nil) {
					return
				}
				rows = append(rows, row)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	return buildSegment(ctx, id, plan.base.spec, matrix, rows, config)
}

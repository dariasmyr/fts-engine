package index

import (
	"context"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

// CompactOptions selects segments and optionally supplies a publication callback.
type CompactOptions struct {
	// SegmentIDs selects adjacent segments in VectorID order. IDs must be unique
	// but may be supplied in any order. Nil selects all segments; a non-nil
	// empty slice selects none. Do not mutate the slice during Compact.
	SegmentIDs []SegmentID
	// BeforePublish runs with the prepared view, including on a no-op.
	BeforePublish BeforePublish
}

// Compact rewrites the live rows of selected committed segments into at most
// one segment. With no options, it compacts the entire view. An empty selection
// or one segment without stale rows leaves the view unchanged. Pending mutations
// must be committed first. Compact accepts at most one options value.
//
// Compact performs no persistence I/O itself. If BeforePublish returns an
// error, the previous view remains searchable. After the callback accepts a
// candidate, publication cannot be canceled.
func (i *Index) Compact(ctx context.Context, options ...CompactOptions) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if len(options) > 1 {
		return ErrInvalidConfig
	}
	var opts CompactOptions
	if len(options) == 1 {
		opts = options[0]
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := i.lockMutations(ctx); err != nil {
		return err
	}
	defer i.unlockMutations()
	return i.compactLocked(ctx, opts)
}

func (i *Index) compactLocked(ctx context.Context, opts CompactOptions) error {
	i.stateMu.RLock()
	preconditions := i.candidatePreconditionsLocked()
	locations := i.locations
	i.stateMu.RUnlock()
	view := preconditions.base
	if preconditions.version != view.version {
		return ErrPendingMutations
	}
	plan, err := planCompaction(ctx, view, opts.SegmentIDs)
	if err != nil {
		return err
	}
	if plan.noChange() && opts.BeforePublish == nil {
		return nil
	}
	compactedView, locations, allocatedSegment, err := compactView(
		ctx, view, locations, plan, preconditions.segmentID, i.config.hnswConfig(),
	)
	if err != nil {
		return err
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	candidate := stateCandidate{
		preconditions:    preconditions,
		view:             compactedView,
		locations:        locations,
		allocatedSegment: allocatedSegment,
	}
	return i.acceptCandidate(ctx, candidate, opts.BeforePublish)
}

// A replacement occupies one contiguous range in view order (VectorID order,
// not SegmentID order). Merging across an unselected segment could interleave
// its VectorIDs with the replacement and violate the persisted row ordering.
type compactionPlan struct {
	base           *IndexView
	start, end     int
	live, physical int
}

func (p compactionPlan) noChange() bool {
	return p.end-p.start <= 1 && p.live == p.physical
}

func planCompaction(ctx context.Context, view *IndexView, ids []SegmentID) (compactionPlan, error) {
	if err := ctx.Err(); err != nil {
		return compactionPlan{}, err
	}
	plan := compactionPlan{base: view, end: len(view.segments)}
	if ids != nil {
		if len(ids) == 0 {
			return compactionPlan{base: view}, nil
		}
		if len(ids) > len(view.segments) {
			return compactionPlan{}, ErrInvalidSegment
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
		plan.start, plan.end = len(view.segments), 0
		for i, item := range view.segments {
			if err := contextcheck.PeriodicError(ctx, i); err != nil {
				return compactionPlan{}, err
			}
			if _, ok := wanted[item.segment.id]; ok {
				plan.start, plan.end = min(plan.start, i), i+1
				delete(wanted, item.segment.id)
			}
		}
		if len(wanted) != 0 || plan.end-plan.start != len(ids) {
			return compactionPlan{}, fmt.Errorf("%w: selection must name adjacent segments in the current view", ErrInvalidSegment)
		}
	}
	for i, item := range view.segments[plan.start:plan.end] {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return compactionPlan{}, err
		}
		physical := item.segment.len()
		live := item.liveness.AllowedOrdinalCount()
		if live < 0 || live > physical || physical > math.MaxInt-plan.physical {
			return compactionPlan{}, ErrInternalState
		}
		plan.physical += physical
		plan.live += live // bounded by the checked physical total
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
) (*IndexView, locationTable, bool, error) {
	if plan.base != view || plan.start < 0 || plan.end < plan.start || plan.end > len(view.segments) {
		return nil, nil, false, ErrInternalState
	}
	if plan.noChange() {
		return view, locations, false, ctx.Err()
	}
	if plan.live > 0 && segmentID == SegmentID(math.MaxUint64) {
		return nil, nil, false, ErrSegmentIDExhausted
	}
	var compacted *segment
	if plan.live > 0 {
		store, rows, err := materializeLiveRows(ctx, plan)
		if err != nil {
			return nil, nil, false, err
		}
		compacted, err = buildSegment(ctx, segmentID, view.spec, store, rows, config)
		if err != nil {
			return nil, nil, false, err
		}
	}

	full := plan.start == 0 && plan.end == len(view.segments)
	if full {
		locations = make(locationTable, plan.live)
	} else if compacted != nil {
		var err error
		locations, err = locations.withReplacement(ctx, compacted)
		if err != nil {
			return nil, nil, false, err
		}
	}
	if full && compacted != nil {
		for ordinal, row := range compacted.rows {
			if err := contextcheck.PeriodicError(ctx, ordinal); err != nil {
				return nil, nil, false, err
			}
			if err := locations.set(row.VectorID, vectorLocation{segment: segmentID, ordinal: vector.Ordinal(ordinal)}); err != nil {
				return nil, nil, false, err
			}
		}
	}

	count := len(view.segments) - (plan.end - plan.start)
	if compacted != nil {
		count++
	}
	segments := make([]segmentView, 0, count)
	segments = append(segments, view.segments[:plan.start]...)
	if compacted != nil {
		segments = append(segments, segmentView{
			segment:  compacted,
			liveness: ordinalset.Full(uint32(compacted.len())),
		})
	}
	segments = append(segments, view.segments[plan.end:]...)
	compactedView, err := newIndexView(
		ctx,
		view.version,
		segments,
		view.spec,
		view.searchLimits,
		view.searchConfig,
	)
	if err != nil {
		return nil, nil, false, err
	}
	return compactedView, locations, compacted != nil, nil
}

func materializeLiveRows(ctx context.Context, plan compactionPlan) (*store.Dense, []VectorRow, error) {
	spec := plan.base.spec
	builder, err := store.NewMutable(spec.Dimensions(), spec.Metric(), plan.live)
	if err != nil {
		return nil, nil, err
	}
	liveRows := make([]VectorRow, 0, plan.live)
	for _, item := range plan.base.segments[plan.start:plan.end] {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		for ordinal, row := range item.segment.rows {
			if err := contextcheck.PeriodicError(ctx, ordinal); err != nil {
				return nil, nil, err
			}
			if !item.liveness.Allows(vector.Ordinal(ordinal)) {
				continue
			}
			if err := builder.AppendRow(item.segment.index.Vectors(), vector.Ordinal(ordinal)); err != nil {
				return nil, nil, err
			}
			liveRows = append(liveRows, row)
		}
	}
	if len(liveRows) != plan.live {
		return nil, nil, ErrInternalState
	}
	store, err := builder.Seal()
	if err != nil {
		return nil, nil, err
	}
	return store, liveRows, nil
}

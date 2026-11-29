package index

import (
	"context"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

// Compact rewrites all live rows from the in-memory committed view into at most
// one immutable segment. It performs no persistence I/O. Pending mutations must
// be committed first.
func (i *Index) Compact(ctx context.Context) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := i.lockMutations(ctx); err != nil {
		return err
	}
	defer i.unlockMutations()

	i.stateMu.RLock()
	preconditions := i.candidatePreconditionsLocked()
	view := preconditions.base
	hnswConfig := i.config.hnswConfig()
	segmentID := preconditions.segmentID
	hasPending := preconditions.version != view.version
	i.stateMu.RUnlock()
	if hasPending {
		return ErrPendingMutations
	}

	if len(view.segments) <= 1 {
		hasStaleOrdinals := false
		for _, item := range view.segments {
			hasStaleOrdinals = hasStaleOrdinals || item.liveness.AllowedOrdinalCount() != item.segment.len()
		}
		if !hasStaleOrdinals {
			return nil
		}
	}

	if view.liveCount > 0 && segmentID == SegmentID(math.MaxUint64) {
		return ErrSegmentIDExhausted
	}
	compactedView, locations, allocatedSegment, err := compactView(ctx, view, segmentID, hnswConfig)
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
	if err := i.validateCandidate(candidate); err != nil {
		return err
	}
	i.publishToMemory(candidate)
	return nil
}

func compactView(
	ctx context.Context,
	view *IndexView,
	segmentID SegmentID,
	config hnsw.Config,
) (*IndexView, locationTable, bool, error) {
	var compacted *segment
	if view.liveCount > 0 {
		var err error
		compacted, err = buildCompactedSegment(ctx, view, segmentID, config)
		if err != nil {
			return nil, nil, false, err
		}
	}

	locations := make(locationTable)
	if compacted != nil {
		for ordinal, row := range compacted.rows {
			if err := contextcheck.PeriodicError(ctx, ordinal); err != nil {
				return nil, nil, false, err
			}
			if err := locations.set(row.VectorID, vectorLocation{segment: segmentID, ordinal: vector.Ordinal(ordinal)}); err != nil {
				return nil, nil, false, err
			}
		}
	}

	var segments []segmentView
	if compacted != nil {
		segments = []segmentView{{
			segment:  compacted,
			liveness: ordinalset.Full(uint32(compacted.len())),
		}}
	}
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

func buildCompactedSegment(
	ctx context.Context,
	view *IndexView,
	segmentID SegmentID,
	config hnsw.Config,
) (*segment, error) {
	store, liveRows, err := materializeLiveRows(ctx, view)
	if err != nil {
		return nil, err
	}
	return buildSegment(ctx, segmentID, view.spec, store, liveRows, config)
}

func materializeLiveRows(ctx context.Context, view *IndexView) (*matrix.Matrix, []VectorRow, error) {
	dimensions := view.spec.Dimensions()
	builder, err := matrix.NewMatrixBuilder(dimensions, view.spec.Metric(), view.liveCount)
	if err != nil {
		return nil, nil, err
	}
	liveRows := make([]VectorRow, view.liveCount)
	liveOrdinal := 0
	for _, item := range view.segments {
		for ordinal, row := range item.segment.rows {
			if err := contextcheck.PeriodicError(ctx, ordinal); err != nil {
				return nil, nil, err
			}
			if !item.liveness.Allows(vector.Ordinal(ordinal)) {
				continue
			}
			if err := builder.AddRow(item.segment.index.Matrix(), vector.Ordinal(ordinal)); err != nil {
				return nil, nil, err
			}
			liveRows[liveOrdinal] = row
			liveOrdinal++
		}
	}
	if liveOrdinal != view.liveCount {
		return nil, nil, ErrInternalState
	}
	store, err := builder.Build()
	if err != nil {
		return nil, nil, err
	}
	return store, liveRows, nil
}

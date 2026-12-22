package index

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// IndexView is an independent handle to one immutable committed state.
// Old views remain usable when the index installs newer views.
type IndexView struct {
	segments     []segmentView
	version      IndexVersion
	liveCount    int
	searchLimits SearchLimits
	searchConfig hnsw.SearchConfig
	spec         vector.Spec
}

// DocumentIDs returns each live document in this committed view exactly once.
// The order is unspecified. The returned slice is owned by the caller.
func (v *IndexView) DocumentIDs(ctx context.Context) ([]document.ID, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if v == nil || v.spec.Dimensions() == 0 {
		return nil, ErrInvalidSegment
	}
	documentIDs := make([]document.ID, 0, v.liveCount)
	for segmentIndex, item := range v.segments {
		if err := contextcheck.PeriodicError(ctx, segmentIndex); err != nil {
			return nil, err
		}
		// A live document version occupies one contiguous VectorID range in one
		// segment, so adjacent live rows are sufficient to suppress its chunks.
		var previous document.ID
		for ordinal, row := range item.segment.rows {
			if err := contextcheck.PeriodicError(ctx, ordinal); err != nil {
				return nil, err
			}
			if !item.liveness.Allows(vector.Ordinal(ordinal)) || row.Chunk.DocID == previous {
				continue
			}
			previous = row.Chunk.DocID
			documentIDs = append(documentIDs, previous)
		}
	}
	return documentIDs, nil
}

// DocumentIDs returns each document in the current committed view exactly once.
// Pending mutations are intentionally excluded. The order is unspecified.
func (i Index) DocumentIDs(ctx context.Context) ([]document.ID, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return i.currentView().DocumentIDs(ctx)
}

func newIndexView(
	ctx context.Context,
	version IndexVersion,
	segments []segmentView,
	spec vector.Spec,
	searchLimits SearchLimits,
	search hnsw.SearchConfig,
) (*IndexView, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if spec.Dimensions() <= 0 {
		return nil, ErrInvalidConfig
	}
	view := &IndexView{
		segments:     segments,
		version:      version,
		searchLimits: searchLimits,
		searchConfig: search,
		spec:         spec,
	}
	for i, segment := range view.segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, err
		}
		if segment.segment == nil || segment.liveness.TotalOrdinalCount() != uint32(segment.segment.len()) {
			return nil, ErrInternalState
		}
		view.liveCount += segment.liveness.AllowedOrdinalCount()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return view, nil
}

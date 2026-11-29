package index

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// CommittedData returns a copy of the committed metadata and one immutable HNSW
// index per metadata segment, in the same order. It performs no I/O and
// rejects pending mutations. The underlying HNSW indexes are shared, not copied.
func (i *Index) CommittedData(ctx context.Context) (IndexMetadata, []*hnsw.Index, error) {
	if ctx == nil {
		return IndexMetadata{}, nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return IndexMetadata{}, nil, err
	}
	i.stateMu.RLock()
	// Validation boundary: a standalone save never changes search visibility.
	// It therefore rejects state that still requires Commit.
	if !i.pending.empty() || i.version != i.view.version {
		i.stateMu.RUnlock()
		return IndexMetadata{}, nil, ErrPendingMutations
	}

	view := i.view
	config := i.config
	version := i.version
	maxAllocatedVectorID := i.maxAllocatedVectorID
	nextSegmentID := i.nextSegmentID
	i.stateMu.RUnlock()

	return snapshotRevision(
		ctx,
		i.id,
		config,
		version,
		maxAllocatedVectorID,
		nextSegmentID,
		view,
	)
}

func snapshotRevision(
	ctx context.Context,
	id IndexID,
	config Config,
	version IndexVersion,
	maxAllocatedVectorID VectorID,
	nextSegmentID SegmentID,
	view *IndexView,
) (IndexMetadata, []*hnsw.Index, error) {
	segments := make([]SegmentMetadata, len(view.segments))
	indexes := make([]*hnsw.Index, len(view.segments))
	for n, item := range view.segments {
		if n%16 == 0 {
			if err := ctx.Err(); err != nil {
				return IndexMetadata{}, nil, err
			}
		}
		segments[n] = SegmentMetadata{
			ID:            item.segment.id,
			Rows:          append([]VectorRow(nil), item.segment.rows...),
			LivenessWords: item.liveness.SnapshotWords(),
		}
		indexes[n] = item.segment.index
	}

	return IndexMetadata{
		ID:                   id,
		Config:               config,
		IndexVersion:         version,
		MaxAllocatedVectorID: maxAllocatedVectorID,
		NextSegmentID:        nextSegmentID,
		Segments:             segments,
	}, indexes, nil
}

package index

import (
	"context"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// Restore reconstructs a writable Index from metadata and matching immutable
// HNSW indexes. Supply one index per metadata segment, in the same order.
// Restore validates both inputs, copies row and liveness data, and performs no I/O.
func Restore(ctx context.Context, metadata IndexMetadata, segmentIndexes []*hnsw.Index) (*Index, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(metadata.Segments) != len(segmentIndexes) {
		return nil, ErrInvalidSegment
	}
	locations := make(locationTable)
	documents, err := scanMetadata(ctx, metadata, &locations)
	if err != nil {
		return nil, err
	}
	config := metadata.Config
	spec, err := vector.NewSpec(config.Dimensions, config.Metric)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	views := make([]segmentView, len(metadata.Segments))
	for i, persisted := range metadata.Segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		index := segmentIndexes[i]
		if err := validateSegmentCompatibility(index, spec, config.Build, len(persisted.Rows)); err != nil {
			return nil, err
		}
		liveness, err := ordinalset.FromWords(uint32(len(persisted.Rows)), persisted.LivenessWords)
		if err != nil {
			return nil, ErrInvalidSegment
		}
		views[i] = segmentView{
			segment:  &segment{id: persisted.ID, rows: slices.Clone(persisted.Rows), index: index},
			liveness: liveness,
		}
	}

	hnswConfig := config.hnswConfig()

	view, err := newIndexView(
		ctx,
		metadata.IndexVersion,
		views,
		spec,
		config.Operational.Search,
		hnswConfig.Search,
	)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return &Index{
		mutationGate:         make(chan struct{}, 1),
		id:                   metadata.ID,
		config:               config,
		spec:                 spec,
		view:                 view,
		version:              metadata.IndexVersion,
		documents:            documents,
		locations:            locations,
		liveVectorCount:      view.liveCount,
		maxAllocatedVectorID: metadata.MaxAllocatedVectorID,
		nextSegmentID:        metadata.NextSegmentID,
	}, nil
}

package semantic

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// SegmentState contains one immutable physical segment and the liveness mask
// belonging to the committed view. Index retains its immutable vector store
// and must not be mutated by state adapters.
type SegmentState struct {
	ID            SegmentID
	Rows          []VectorRow
	LivenessWords []uint64
	Index         *hnsw.Index
}

// exportState takes ownership of livenessWords. Callers must pass detached
// storage; Rows still requires a copy because the segment retains its slice.
func (s *segment) exportState(livenessWords []uint64) SegmentState {
	if s == nil {
		return SegmentState{}
	}
	return SegmentState{
		ID:            s.id,
		Rows:          append([]VectorRow(nil), s.rows...),
		LivenessWords: livenessWords,
		Index:         s.index,
	}
}

// CommittedIndexState contains everything required to reconstruct one
// committed Index revision and continue writing after a process restart.
// Pending mutations are intentionally excluded.
type CommittedIndexState struct {
	ID                   IndexID
	Config               IndexConfig
	Revision             Revision
	MaxAllocatedVectorID VectorID
	NextSegmentID        SegmentID
	Segments             []SegmentState
}

// ExportState returns a persistence-neutral in-memory copy of the committed
// index. It performs no persistence I/O. Pending mutations must be committed
// first so the returned value has one clear revision and one matching IndexView.
func (i *Index) ExportState(ctx context.Context) (*CommittedIndexState, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	i.stateMu.RLock()
	// Validation boundary: a standalone export never changes search visibility.
	// It therefore rejects state that still requires Commit.
	if !i.state.pending.empty() || i.state.revision != i.state.view.revision {
		i.stateMu.RUnlock()
		return nil, ErrPendingMutations
	}

	view := i.state.view
	config := i.config
	revision := i.state.revision
	maxAllocatedVectorID := i.state.maxAllocatedVectorID
	nextSegmentID := i.state.nextSegmentID
	i.stateMu.RUnlock()

	return exportCommittedState(
		ctx,
		i.id,
		config,
		revision,
		maxAllocatedVectorID,
		nextSegmentID,
		view,
	)
}

func exportCommittedState(
	ctx context.Context,
	id IndexID,
	config IndexConfig,
	revision Revision,
	maxAllocatedVectorID VectorID,
	nextSegmentID SegmentID,
	view *IndexView,
) (*CommittedIndexState, error) {
	segments := make([]SegmentState, len(view.segments))
	for n, item := range view.segments {
		if n%16 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		segments[n] = item.segment.exportState(item.liveness.SnapshotWords())
	}

	return &CommittedIndexState{
		ID:                   id,
		Config:               config,
		Revision:             revision,
		MaxAllocatedVectorID: maxAllocatedVectorID,
		NextSegmentID:        nextSegmentID,
		Segments:             segments,
	}, nil
}

// Restore validates a state and reconstructs a writable in-memory Index with an
// empty pending batch. It performs no persistence I/O.
func Restore(ctx context.Context, state CommittedIndexState) (*Index, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if err := state.Config.ValidateCanonical(); err != nil {
		return nil, ErrInvalidConfig
	}
	config := state.Config
	if state.ID == (IndexID{}) || state.NextSegmentID == 0 {
		return nil, ErrInternalState
	}
	if len(state.Segments) > config.Operational.Capacity.MaxSegments {
		return nil, ErrCapacityExceeded
	}

	spec, err := vector.NewSpec(config.Dimensions, config.Metric)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	views := make([]segmentView, len(state.Segments))
	locations := newLocationTable()
	documents := make(map[fts.DocID]documentVectors)
	segmentIDs := make(map[SegmentID]struct{}, len(state.Segments))
	var maxVectorID VectorID
	var maxSegmentID SegmentID
	var previousVectorID VectorID

	// newSegment validates every physical row, including stale rows, within one
	// segment. This loop adds only cross-segment invariants while it constructs
	// the restored locations and document versions, avoiding a second row scan.
	for segmentIndex, persisted := range state.Segments {
		if segmentIndex%16 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}

		if persisted.Index == nil || persisted.Index.Matrix() == nil {
			return nil, ErrInvalidSegment
		}
		physical, err := newSegment(
			ctx,
			persisted.ID,
			spec,
			persisted.Index,
			persisted.Rows,
		)
		if err != nil {
			return nil, err
		}
		liveness, err := ordinalset.FromWords(uint32(physical.len()), persisted.LivenessWords)
		if err != nil {
			return nil, ErrInvalidSegment
		}
		views[segmentIndex] = segmentView{segment: physical, liveness: liveness}

		segmentID := physical.segmentID()
		if _, exists := segmentIDs[segmentID]; exists {
			return nil, ErrInvalidSegment
		}
		segmentIDs[segmentID] = struct{}{}
		maxSegmentID = max(maxSegmentID, segmentID)
		if len(physical.rows) > 0 {
			if previousVectorID >= physical.rows[0].VectorID {
				return nil, ErrInvalidSegment
			}
			previousVectorID = physical.rows[len(physical.rows)-1].VectorID
			maxVectorID = previousVectorID
		}
		for ordinal, row := range physical.rows {
			if err := contextcheck.PeriodicError(ctx, ordinal); err != nil {
				return nil, err
			}
			if !liveness.Allows(vector.Ordinal(ordinal)) {
				continue
			}

			version := documents[row.Chunk.DocID]
			if version.count == 0 {
				version.first = row.VectorID
			} else {
				first, exists := locations.get(version.first)
				if !exists || first.segment != segmentID || row.VectorID != version.vectorID(version.count) {
					return nil, ErrInvalidSegment
				}
			}
			if err := locations.set(row.VectorID, vectorLocation{segment: segmentID, ordinal: vector.Ordinal(ordinal)}); err != nil {
				return nil, err
			}
			version.count++
			documents[row.Chunk.DocID] = version
		}
	}

	if state.MaxAllocatedVectorID < maxVectorID || state.NextSegmentID <= maxSegmentID {
		return nil, ErrInternalState
	}

	hnswConfig := config.hnswConfig()

	view, err := newIndexView(
		ctx,
		state.Revision,
		views,
		spec,
		config.Operational.Search,
		hnswConfig.Search,
	)
	if err != nil {
		return nil, err
	}
	if view.liveCount > config.Operational.Capacity.MaxLiveVectors {
		return nil, ErrCapacityExceeded
	}
	staleCount := 0
	for _, view := range views {
		staleCount += view.segment.len() - view.liveness.AllowedOrdinalCount()
	}
	if staleCount > config.Operational.Capacity.MaxStaleVectors {
		return nil, ErrCapacityExceeded
	}
	for _, version := range documents {
		if version.count > config.Operational.Ingestion.MaxChunksPerDocument {
			return nil, ErrInvalidSegment
		}
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	return &Index{
		mutationGate: make(chan struct{}, 1),
		id:           state.ID,
		config:       config,
		spec:         spec,
		state: indexState{
			view:                 view,
			revision:             state.Revision,
			documents:            documents,
			locations:            locations,
			liveVectorCount:      view.liveCount,
			maxAllocatedVectorID: state.MaxAllocatedVectorID,
			nextSegmentID:        state.NextSegmentID,
		},
	}, nil
}

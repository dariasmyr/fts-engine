package index

import (
	"context"
	"iter"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// segmentSnapshot pairs detached metadata with a private handle to immutable graph and row data.
type segmentSnapshot struct {
	segmentMetadata
	Index *hnsw.Index
}

// indexSnapshot represents a committed revision or a candidate awaiting publication.
type indexSnapshot struct {
	Revision  indexRevision
	Segments  []segmentSnapshot
	additions []pendingVector
}

// AddedVectors yields canonical prepared vectors in increasing VectorID order, before any
// quantization. Borrow them only during Save. Standalone snapshots and
// compaction-only candidates have no additions.
func (s indexSnapshot) AddedVectors() iter.Seq2[VectorID, vector.Vector] {
	return func(yield func(VectorID, vector.Vector) bool) {
		for _, p := range s.additions {
			if !yield(p.row.VectorID, p.vector) {
				return
			}
		}
	}
}

// Metadata projects the snapshot for metadata-only codecs. The projection
// shares row and liveness slices with the snapshot, never with the live index.
func (s indexSnapshot) Metadata() indexMetadata {
	segments := make([]segmentMetadata, len(s.Segments))
	for i := range s.Segments {
		segments[i] = s.Segments[i].segmentMetadata
	}
	return indexMetadata{indexRevision: s.Revision, Segments: segments}
}

func (i Index) snapshotCandidate(
	ctx context.Context,
	candidate stateCandidate,
) (indexSnapshot, error) {
	preconditions := candidate.preconditions
	revision := indexRevision{ID: i.state.id, Config: i.state.config, IndexVersion: preconditions.version,
		MaxAllocatedVectorID: preconditions.maxAllocatedVectorID, NextSegmentID: candidate.nextSegmentID}
	s, err := snapshotRevision(ctx, revision, candidate.view)
	if err == nil && candidate.resetPending {
		s.additions = i.state.pending.additions
	}
	return s, err
}

// capture returns the committed state, rejecting pending mutations. Only the
// underlying graph and vector data are shared with the searchable view.
func capture(ctx context.Context, i Index) (indexSnapshot, error) {
	if ctx == nil {
		return indexSnapshot{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return indexSnapshot{}, err
	}
	i.state.indexFieldsMu.RLock()
	if i.hasPendingChanges() {
		i.state.indexFieldsMu.RUnlock()
		return indexSnapshot{}, ErrPendingMutations
	}

	view := i.state.view
	revision := indexRevision{ID: i.state.id, Config: i.state.config, IndexVersion: i.state.version, MaxAllocatedVectorID: i.state.maxAllocatedVectorID, NextSegmentID: i.state.nextSegmentID}
	i.state.indexFieldsMu.RUnlock()
	return snapshotRevision(ctx, revision, view)
}

func snapshotRevision(
	ctx context.Context,
	revision indexRevision,
	view *IndexView,
) (indexSnapshot, error) {
	segments := make([]segmentSnapshot, len(view.segments))
	for n, item := range view.segments {
		if n%16 == 0 {
			if err := ctx.Err(); err != nil {
				return indexSnapshot{}, err
			}
		}
		handle := *item.segment.index
		segments[n] = segmentSnapshot{Index: &handle, segmentMetadata: segmentMetadata{
			ID:            item.segment.id,
			Rows:          append([]vectorRow(nil), item.segment.rows...),
			LivenessWords: item.liveness.SnapshotWords(),
		}}
	}

	return indexSnapshot{Revision: revision, Segments: segments}, nil
}

// restore reconstructs a writable index from a snapshot. It validates the
// untrusted state and takes its own handles to the immutable graph and vector data.
func restore(ctx context.Context, snapshot indexSnapshot) (Index, error) {
	if ctx == nil {
		return Index{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Index{}, err
	}
	metadata := snapshot.Revision
	locations := make(locationTable)
	documents, err := scanSegments(ctx, metadata, len(snapshot.Segments), func(i int) segmentMetadata {
		return snapshot.Segments[i].segmentMetadata
	}, &locations)
	if err != nil {
		return Index{}, err
	}
	config := metadata.Config
	spec, err := vector.NewSpec(config.Dimensions)
	if err != nil {
		return Index{}, ErrInvalidConfig
	}
	views := make([]segmentView, len(snapshot.Segments))
	for i, persisted := range snapshot.Segments {
		if err := ctx.Err(); err != nil {
			return Index{}, err
		}
		if err := validateSegmentCompatibility(persisted.Index, config, len(persisted.Rows)); err != nil {
			return Index{}, err
		}
		liveness, err := ordinalset.FromWords(uint32(len(persisted.Rows)), persisted.LivenessWords)
		if err != nil {
			return Index{}, ErrInvalidSegment
		}
		handle := *persisted.Index
		views[i] = segmentView{
			segment:  &segment{id: persisted.ID, rows: slices.Clone(persisted.Rows), index: &handle},
			liveness: liveness,
		}
	}

	return newCommittedIndex(ctx, metadata, spec, views, documents, locations)
}

func newCommittedIndex(
	ctx context.Context,
	metadata indexRevision,
	spec vector.Spec,
	views []segmentView,
	documents map[document.ID]documentVectors,
	locations locationTable,
) (Index, error) {
	config := metadata.Config
	view, err := newIndexView(
		ctx,
		metadata.IndexVersion,
		views,
		spec,
		config.Operational.Search,
		config.hnswConfig().Search,
	)
	if err != nil {
		return Index{}, err
	}
	if err := ctx.Err(); err != nil {
		return Index{}, err
	}

	return Index{state: &indexState{
		committedMaxVectorID: metadata.MaxAllocatedVectorID,
		writerGate:           make(chan struct{}, 1),
		id:                   metadata.ID,
		config:               config,
		spec:                 spec,
		view:                 view,
		version:              metadata.IndexVersion,
		documents:            documents,
		committedDocuments:   len(documents),
		locations:            locations,
		liveVectorCount:      view.liveCount,
		maxAllocatedVectorID: metadata.MaxAllocatedVectorID,
		nextSegmentID:        metadata.NextSegmentID,
	}}, nil
}

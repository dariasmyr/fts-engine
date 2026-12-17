package index

import (
	"context"
	"iter"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// SegmentSnapshot pairs detached row and liveness metadata with its immutable physical index.
type SegmentSnapshot struct {
	SegmentMetadata
	Index *hnsw.Index
}

// Snapshot represents a committed revision or a candidate awaiting publication.
type Snapshot struct {
	Revision  Revision
	Segments  []SegmentSnapshot
	additions []pendingVector
}

// AddedVectors yields the prepared vectors of a pending Int8 commit, before
// quantization. It is empty on standalone snapshots and compact-only candidates.
// Consumers needing exact vectors after publication must capture them here.
func (s Snapshot) AddedVectors() iter.Seq2[VectorID, vector.Vector] {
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
func (s Snapshot) Metadata() IndexMetadata {
	segments := make([]SegmentMetadata, len(s.Segments))
	for i := range s.Segments {
		segments[i] = s.Segments[i].SegmentMetadata
	}
	return IndexMetadata{Revision: s.Revision, Segments: segments}
}

func (i *Index) snapshotCandidate(
	ctx context.Context,
	candidate stateCandidate,
) (Snapshot, error) {
	preconditions := candidate.preconditions
	revision := Revision{ID: i.id, Config: i.config, IndexVersion: preconditions.version,
		MaxAllocatedVectorID: preconditions.maxAllocatedVectorID, NextSegmentID: candidate.nextSegmentID}
	s, err := snapshotRevision(ctx, revision, candidate.view)
	if err == nil && candidate.resetPending && i.config.Representation == vector.Int8 {
		s.additions = slices.Clone(i.pending.additions)
	}
	return s, err
}

// Snapshot returns the committed state, rejecting pending mutations. Physical
// indexes are shared; rows and liveness are detached from the searchable view.
func (i *Index) Snapshot(ctx context.Context) (Snapshot, error) {
	if ctx == nil {
		return Snapshot{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	i.indexFieldsMu.RLock()
	// Validation boundary: a standalone save never changes search visibility.
	// It therefore rejects state that still requires Commit.
	if !i.pending.empty() || i.version != i.view.version {
		i.indexFieldsMu.RUnlock()
		return Snapshot{}, ErrPendingMutations
	}

	view := i.view
	revision := Revision{ID: i.id, Config: i.config, IndexVersion: i.version, MaxAllocatedVectorID: i.maxAllocatedVectorID, NextSegmentID: i.nextSegmentID}
	i.indexFieldsMu.RUnlock()
	return snapshotRevision(ctx, revision, view)
}

func snapshotRevision(
	ctx context.Context,
	revision Revision,
	view *IndexView,
) (Snapshot, error) {
	segments := make([]SegmentSnapshot, len(view.segments))
	for n, item := range view.segments {
		if n%16 == 0 {
			if err := ctx.Err(); err != nil {
				return Snapshot{}, err
			}
		}
		segments[n] = SegmentSnapshot{Index: item.segment.index, SegmentMetadata: SegmentMetadata{
			ID:            item.segment.id,
			Rows:          append([]VectorRow(nil), item.segment.rows...),
			LivenessWords: item.liveness.SnapshotWords(),
		}}
	}

	return Snapshot{Revision: revision, Segments: segments}, nil
}

// Restore reconstructs a writable index from a snapshot. It validates the
// untrusted state, copies rows and liveness, and shares the immutable indexes.
func Restore(ctx context.Context, snapshot Snapshot) (*Index, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	metadata := snapshot.Revision
	locations := make(locationTable)
	documents, err := scanSegments(ctx, metadata, len(snapshot.Segments), func(i int) SegmentMetadata {
		return snapshot.Segments[i].SegmentMetadata
	}, &locations)
	if err != nil {
		return nil, err
	}
	config := metadata.Config
	spec, err := vector.NewSpec(config.Dimensions)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	views := make([]segmentView, len(snapshot.Segments))
	for i, persisted := range snapshot.Segments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		index := persisted.Index
		if err := ValidateSegmentCompatibility(index, config, len(persisted.Rows)); err != nil {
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
		writerGate:           make(chan struct{}, 1),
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

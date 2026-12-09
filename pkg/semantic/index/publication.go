package index

import (
	"context"
)

// BeforePublish is an optional callback for [Index.Commit] and [Index.Compact].
// The index passes it a [Snapshot] of the proposed new view while searches
// still use the old view. Return nil to publish the new view, or an error to
// keep the old one. A rejected commit leaves its pending changes available for retry.
//
// For example, an application can reject a commit that exceeds its segment budget:
//
//	err := idx.Commit(ctx, func(next index.Snapshot) error {
//		if len(next.Segments) > maxSegments {
//			return fmt.Errorf("segment budget exceeded: %d > %d", len(next.Segments), maxSegments)
//		}
//		return nil
//	})
//
// Snapshot metadata is detached; the underlying HNSW indexes are immutable.
// Mutations wait until the callback returns. It may search the same index,
// but must not mutate it or call Commit or Compact on it.
type BeforePublish func(Snapshot) error

type candidatePreconditions struct {
	version              IndexVersion
	segmentID            SegmentID
	maxAllocatedVectorID VectorID
	base                 *IndexView
}

type stateCandidate struct {
	preconditions candidatePreconditions
	view          *IndexView
	locations     locationTable
	nextSegmentID SegmentID
	resetPending  bool
}

// publishCandidate is shared by commit and compaction. The caller holds the
// mutation gate from preparation through publication.
func (i *Index) publishCandidate(ctx context.Context, candidate stateCandidate, beforePublish BeforePublish) error {
	// Validation boundary: reject any mismatch between the prepared candidate
	// and the mutable state before invoking a callback with external side effects.
	if err := i.validateCandidate(candidate); err != nil {
		return err
	}
	if beforePublish != nil {
		snapshot, err := i.snapshotCandidate(ctx, candidate)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := beforePublish(snapshot); err != nil {
			return err
		}
	} else if err := ctx.Err(); err != nil {
		return err
	}

	// State transition: after acceptance, the in-memory publish cannot be
	// canceled or fail without diverging from the externally committed state.
	i.publishToMemory(candidate)
	return nil
}

// candidatePreconditionsLocked captures the mutable state that must still
// match when a prepared view is published. The caller must hold indexFieldsMu.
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
	i.indexFieldsMu.RLock()
	defer i.indexFieldsMu.RUnlock()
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
	i.indexFieldsMu.Lock()
	defer i.indexFieldsMu.Unlock()
	i.view = candidate.view
	i.locations = candidate.locations
	if candidate.resetPending {
		i.pending.reset()
	}
	i.nextSegmentID = candidate.nextSegmentID
}

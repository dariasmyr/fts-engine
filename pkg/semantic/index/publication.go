package index

import (
	"context"
	"errors"
)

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

// applyCandidate runs under the writer gate, without holding indexFieldsMu
// across I/O. Readers keep using the old view until the final swap.
func (i *Index) applyCandidate(ctx context.Context, candidate stateCandidate) error {
	if err := i.validateCandidate(candidate); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var saveErr error
	if i.persistence != nil {
		next, err := i.snapshotCandidate(ctx, candidate)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		base := Revision{
			ID: i.id, Config: i.config,
			IndexVersion:         candidate.preconditions.base.version,
			MaxAllocatedVectorID: i.committedMaxVectorID,
			NextSegmentID:        candidate.preconditions.segmentID,
		}
		saveErr = i.persistence.Save(ctx, base, next)
		if saveErr != nil && !errors.Is(saveErr, ErrIndeterminate) {
			return saveErr
		}
	}
	// No cancellation point after installation, even if durability is uncertain.
	i.applyToMemory(candidate)
	return saveErr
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

// applyToMemory is non-failing after validation while the caller continues
// to hold the mutation gate.
func (i *Index) applyToMemory(candidate stateCandidate) {
	i.indexFieldsMu.Lock()
	defer i.indexFieldsMu.Unlock()
	i.view = candidate.view
	i.committedDocuments = len(i.documents)
	i.locations = candidate.locations
	i.committedMaxVectorID = candidate.preconditions.maxAllocatedVectorID
	if candidate.resetPending {
		i.pending.reset()
	}
	i.nextSegmentID = candidate.nextSegmentID
}

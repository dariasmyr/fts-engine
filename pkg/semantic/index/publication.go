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
func (i Index) applyCandidate(ctx context.Context, candidate stateCandidate) error {
	if err := i.validateCandidate(candidate); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var saveErr error
	if i.state.persistence != nil {
		next, err := i.snapshotCandidate(ctx, candidate)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		base := indexRevision{
			ID: i.state.id, Config: i.state.config,
			IndexVersion:         candidate.preconditions.base.version,
			MaxAllocatedVectorID: i.state.committedMaxVectorID,
			NextSegmentID:        candidate.preconditions.segmentID,
		}
		saveErr = i.state.persistence.saveCandidate(ctx, base, next)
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
func (i Index) candidatePreconditionsLocked() candidatePreconditions {
	return candidatePreconditions{
		version:              i.state.version,
		segmentID:            i.state.nextSegmentID,
		maxAllocatedVectorID: i.state.maxAllocatedVectorID,
		base:                 i.state.view,
	}
}

func (i Index) validateCandidate(candidate stateCandidate) error {
	if candidate.view == nil || candidate.locations == nil || len(candidate.locations) != candidate.view.liveCount {
		return ErrInternalState
	}
	i.state.indexFieldsMu.RLock()
	defer i.state.indexFieldsMu.RUnlock()
	if candidate.preconditions.version != i.state.version ||
		candidate.preconditions.segmentID != i.state.nextSegmentID ||
		candidate.preconditions.maxAllocatedVectorID != i.state.maxAllocatedVectorID ||
		candidate.preconditions.base != i.state.view {
		return ErrInternalState
	}
	return nil
}

// applyToMemory is non-failing after validation while the caller continues
// to hold the mutation gate.
func (i Index) applyToMemory(candidate stateCandidate) {
	i.state.indexFieldsMu.Lock()
	defer i.state.indexFieldsMu.Unlock()
	i.state.view = candidate.view
	i.state.committedDocuments = len(i.state.documents)
	i.state.locations = candidate.locations
	i.state.committedMaxVectorID = candidate.preconditions.maxAllocatedVectorID
	if candidate.resetPending {
		i.state.pending.reset()
	}
	i.state.nextSegmentID = candidate.nextSegmentID
}

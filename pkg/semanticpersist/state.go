package semanticpersist

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

func encodeCommittedState(
	ctx context.Context,
	committed *semantic.CommittedIndexState,
	pipeline *service.PipelineConfig,
	limits Limits,
) ([]byte, generationformat.FileRef, error) {
	if committed == nil {
		return nil, generationformat.FileRef{}, ErrCorrupt
	}
	segments := committed.Segments
	state := generationformat.IndexState{
		ID:                   committed.ID,
		Config:               committed.Config,
		Pipeline:             pipeline,
		Revision:             committed.Revision,
		MaxAllocatedVectorID: committed.MaxAllocatedVectorID,
		NextSegmentID:        committed.NextSegmentID,
		Segments:             make([]generationformat.SegmentState, len(segments)),
	}
	for i, segment := range segments {
		if err := ctx.Err(); err != nil {
			return nil, generationformat.FileRef{}, err
		}
		state.Segments[i] = generationformat.SegmentState{
			ID:            segment.ID,
			Rows:          segment.Rows,
			LivenessWords: segment.LivenessWords,
		}
	}
	if err := validatePersistedConfig(state); err != nil {
		return nil, generationformat.FileRef{}, mapFormatError(err)
	}
	data, ref, err := generationformat.EncodeState(state, generationFormatConfig(limits))
	if err != nil {
		return nil, generationformat.FileRef{}, mapFormatError(err)
	}
	for _, segment := range segments {
		if err := validateSegmentIndex(segment.Index, committed.Config, limits); err != nil {
			return nil, generationformat.FileRef{}, err
		}
	}
	return data, ref, nil
}

func restoreIndex(
	ctx context.Context,
	persisted persistedGeneration,
	store segmentStore,
) (*semantic.Index, error) {
	config := persisted.state.Config
	segments := make([]semantic.SegmentState, len(persisted.state.Segments))

	for i, stateSegment := range persisted.state.Segments {
		ref := persisted.manifest.Segments[i]
		metadata := semantic.SegmentState{
			ID:            stateSegment.ID,
			Rows:          stateSegment.Rows,
			LivenessWords: stateSegment.LivenessWords,
		}

		index, err := store.open(ctx, ref, config)
		if err != nil {
			return nil, err
		}

		metadata.Index = index
		segments[i] = metadata
	}

	index, err := semantic.Restore(
		ctx,
		semantic.CommittedIndexState{
			ID:                   persisted.state.ID,
			Config:               config,
			Revision:             persisted.state.Revision,
			MaxAllocatedVectorID: persisted.state.MaxAllocatedVectorID,
			NextSegmentID:        persisted.state.NextSegmentID,
			Segments:             segments,
		},
	)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: restore semantic index: %v", ErrCorrupt, err)
	}
	return index, nil
}

func validatePersistedConfig(state generationformat.IndexState) error {
	if err := state.Config.ValidateCanonical(); err != nil {
		return generationformat.ErrCorrupt
	}
	if state.Pipeline != nil {
		if state.Pipeline.EncodingBehaviorVersion != service.CurrentEncodingBehaviorVersion {
			return generationformat.ErrUnsupportedVersion
		}
		if err := state.Pipeline.ValidateCanonical(state.Config); err != nil {
			return generationformat.ErrCorrupt
		}
	}
	return nil
}

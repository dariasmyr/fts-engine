package semanticpersist

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

func validateImmutableLineage(
	current generationformat.IndexState,
	candidate generationformat.IndexState,
) error {
	if current.ID != candidate.ID {
		return ErrIndexIdentityMismatch
	}
	if current.Config != candidate.Config {
		return ErrImmutableConfigMismatch
	}
	if (current.Pipeline == nil) != (candidate.Pipeline == nil) {
		return ErrPersistenceModeMismatch
	}
	if current.Pipeline != nil && *current.Pipeline != *candidate.Pipeline {
		return ErrImmutableConfigMismatch
	}
	return nil
}

func validateCommittedLineage(
	current generationformat.IndexState,
	committed *semantic.CommittedIndexState,
	pipeline *service.PipelineConfig,
) error {
	if committed == nil {
		return ErrCorrupt
	}
	candidate := generationformat.IndexState{
		ID:       committed.ID,
		Config:   committed.Config,
		Pipeline: pipeline,
	}
	return validateImmutableLineage(current, candidate)
}

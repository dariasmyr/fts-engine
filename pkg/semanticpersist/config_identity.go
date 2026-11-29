package semanticpersist

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

func validateImmutableLineage(
	current generationformat.IndexState,
	candidateID semantic.IndexID,
	candidateConfig semantic.IndexConfig,
	candidatePipeline *service.PipelineConfig,
) error {
	if current.ID != candidateID {
		return ErrIndexIdentityMismatch
	}
	if current.Config != candidateConfig {
		return ErrImmutableConfigMismatch
	}
	if (current.Pipeline == nil) != (candidatePipeline == nil) {
		return ErrPersistenceModeMismatch
	}
	if current.Pipeline != nil && *current.Pipeline != *candidatePipeline {
		return ErrImmutableConfigMismatch
	}
	return nil
}

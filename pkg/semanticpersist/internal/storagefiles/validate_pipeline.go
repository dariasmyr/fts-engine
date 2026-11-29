package storagefiles

import (
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

// ValidateStoredPipeline checks the encoder version and the saved contract.
func ValidateStoredPipeline(config index.Config, pipeline *service.PipelineConfig) error {
	if pipeline == nil {
		return nil
	}
	if pipeline.EncodingBehaviorVersion != service.CurrentEncodingBehaviorVersion {
		return ErrUnsupportedVersion
	}
	if err := pipeline.ValidateCanonical(config); err != nil {
		return fmt.Errorf("%w: pipeline: %w", ErrCorrupt, err)
	}
	return nil
}

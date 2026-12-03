package persistence

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/generationcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

func checkSameIndex(
	current statecodec.IndexMetadata,
	candidateID index.IndexID,
	candidateConfig index.Config,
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

// validateStoredPipeline checks the encoder version and the saved contract.
func validateStoredPipeline(config index.Config, pipeline *service.PipelineConfig) error {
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

func (o *operation) validateReferences(ctx context.Context, generation generationDescriptor) error {
	if err := validateStoredPipeline(generation.metadata.Config, generation.metadata.Pipeline); err != nil {
		return err
	}
	if err := validateMatrixReferences(ctx, generation.metadata.IndexMetadata, generation.manifest.Segments); err != nil {
		return err
	}
	return validateOpenReferences(generation.manifestRef.Size, generation.manifest, generation.metadata.Config.Dimensions, o.settings.limits)
}

func validateOpenReferences(manifestBytes uint64, value generationcodec.Manifest, dimensions int, limits Limits) error {
	if value.MetadataRef.Size > limits.MaxFileBytes {
		return ErrLimitExceeded
	}
	estimate := manifestBytes
	vectorsLimit, graphLimit := limits.maxVectorFileBytes(), limits.maxGraphFileBytes()
	components := []struct{ size, multiplier uint64 }{{value.MetadataRef.Size, 16}}
	for _, segment := range value.Segments {
		if segment.Vectors.Size > vectorsLimit || segment.Graph.Size > graphLimit {
			return ErrLimitExceeded
		}
		components = append(
			components,
			struct{ size, multiplier uint64 }{segment.Vectors.Size, 4},
			struct{ size, multiplier uint64 }{segment.Graph.Size, 8},
		)
	}
	for _, component := range components {
		weighted, ok := binio.CheckedMultiplyUint64(component.size, component.multiplier)
		if !ok {
			return ErrLimitExceeded
		}
		estimate, ok = binio.CheckedAddUint64(estimate, weighted)
		if !ok {
			return ErrLimitExceeded
		}
	}
	if dimensions < 0 || dimensions > limits.MaxDimensions {
		return ErrLimitExceeded
	}
	scratchBytes, ok := binio.CheckedMultiplyUint64(uint64(dimensions), 8)
	if !ok {
		return ErrLimitExceeded
	}
	estimate, ok = binio.CheckedAddUint64(estimate, scratchBytes)
	if !ok || estimate > limits.MaxOpenBytes {
		return ErrLimitExceeded
	}
	return nil
}

func validateSegmentRefs(refs []generationcodec.SegmentRef) error {
	for _, ref := range refs {
		if !validSegmentRef(ref) {
			return ErrCorrupt
		}
	}
	return nil
}

// This checks SVEC shape metadata
// without opening a file; Load still checks spec, graph binding and topology.
func validateMatrixReferences(ctx context.Context, metadata index.IndexMetadata, refs []generationcodec.SegmentRef) error {
	if len(metadata.Segments) != len(refs) {
		return ErrCorrupt
	}
	for i, segment := range metadata.Segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return err
		}
		size, err := store.FileSize(len(segment.Rows), metadata.Config.Dimensions)
		if err != nil || size != refs[i].Vectors.Size {
			return fmt.Errorf("%w: segment %d matrix size disagrees with state", ErrCorrupt, segment.ID)
		}
	}
	return ctx.Err()
}

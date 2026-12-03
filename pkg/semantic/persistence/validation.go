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
	return validateGenerationLoadBudget(generation.manifestRef.Size, generation.manifest, generation.metadata.Config.Dimensions, o.settings.limits)
}

// validateGenerationLoadBudget checks file sizes and the estimated memory needed
// to load a generation, based on the manifest and vector dimensions.
func validateGenerationLoadBudget(manifestBytes uint64, value generationcodec.Manifest, dimensions int, limits Limits) error {
	if value.MetadataRef.Size > limits.MaxFileBytes {
		return ErrLimitExceeded
	}
	estimatedLoadBytes := manifestBytes
	vectorsLimit, graphLimit := limits.maxVectorFileBytes(), limits.maxGraphFileBytes()
	add := func(size, multiplier uint64) bool {
		estimatedFileBytes, ok := binio.CheckedMultiplyUint64(size, multiplier)
		if !ok {
			return false
		}
		estimatedLoadBytes, ok = binio.CheckedAddUint64(estimatedLoadBytes, estimatedFileBytes)
		return ok
	}
	if !add(value.MetadataRef.Size, 16) {
		return ErrLimitExceeded
	}
	for _, segment := range value.Segments {
		if segment.VectorsFile.Size > vectorsLimit || segment.GraphFile.Size > graphLimit {
			return ErrLimitExceeded
		}
		if !add(segment.VectorsFile.Size, 4) || !add(segment.GraphFile.Size, 8) {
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
	estimatedLoadBytes, ok = binio.CheckedAddUint64(estimatedLoadBytes, scratchBytes)
	if !ok || estimatedLoadBytes > limits.MaxLoadBytes {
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
		if err != nil || size != refs[i].VectorsFile.Size {
			return fmt.Errorf("%w: segment %d matrix size disagrees with state", ErrCorrupt, segment.ID)
		}
	}
	return ctx.Err()
}

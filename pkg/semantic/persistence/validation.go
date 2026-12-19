package persistence

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func checkSameIndex(
	current statecodec.State,
	candidateID index.IndexID,
	candidateConfig index.Config,
	candidatePipeline *encoding.PipelineContract,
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
func validateStoredPipeline(config index.Config, pipeline *encoding.PipelineContract) error {
	if pipeline == nil {
		return nil
	}
	if pipeline.EncodingBehaviorVersion != encoding.CurrentEncodingBehaviorVersion {
		return ErrUnsupportedVersion
	}
	if err := pipeline.ValidateCanonical(config); err != nil {
		return fmt.Errorf("%w: pipeline: %w", ErrCorrupt, err)
	}
	return nil
}

func validateReferences(ctx context.Context, generation storedGeneration, baseBytes uint64, limits Limits) error {
	if err := validateStoredPipeline(generation.metadata.Config, generation.metadata.Pipeline); err != nil {
		return err
	}
	if err := validateVectorFileSizes(ctx, generation.metadata.IndexMetadata, generation.manifest.Segments); err != nil {
		return err
	}
	return checkLoadScratch(baseBytes, generation.metadata.Config.Dimensions, limits)
}

// validateGenerationLoadBudget checks file sizes and the estimated memory needed
// to load a generation, based on the manifest and vector dimensions.
func validateGenerationLoadBudget(manifestBytes uint64, value manifestcodec.Manifest, dimensions int, limits Limits) error {
	base, err := estimateLoadBytes(manifestBytes, value, limits)
	if err != nil {
		return err
	}
	return checkLoadScratch(base, dimensions, limits)
}

func estimateLoadBytes(manifestBytes uint64, value manifestcodec.Manifest, limits Limits) (uint64, error) {
	if value.MetadataRef.Size > limits.MaxFileBytes {
		return 0, ErrLimitExceeded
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
		return 0, ErrLimitExceeded
	}
	for _, segment := range value.Segments {
		if segment.VectorsFile.Size > vectorsLimit || segment.GraphFile.Size > graphLimit {
			return 0, ErrLimitExceeded
		}
		if !add(segment.VectorsFile.Size, 4) || !add(segment.GraphFile.Size, 8) {
			return 0, ErrLimitExceeded
		}
	}
	if estimatedLoadBytes > limits.MaxLoadBytes {
		return 0, ErrLimitExceeded
	}
	return estimatedLoadBytes, nil
}

func checkLoadScratch(estimatedLoadBytes uint64, dimensions int, limits Limits) error {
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

func validateSegmentRefs(refs []manifestcodec.SegmentRef) error {
	for _, ref := range refs {
		if !validSegmentRef(ref) {
			return ErrCorrupt
		}
	}
	return nil
}

// This checks SVEC shape metadata
// without opening a file; Open still checks spec, graph binding and topology.
func validateVectorFileSizes(ctx context.Context, metadata index.IndexMetadata, refs []manifestcodec.SegmentRef) error {
	if len(metadata.Segments) != len(refs) {
		return ErrCorrupt
	}
	for i, segment := range metadata.Segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return err
		}
		size, err := vector.FileSize(len(segment.Rows), metadata.Config.Dimensions)
		if err != nil || size != refs[i].VectorsFile.Size {
			return fmt.Errorf("%w: segment %d vector file size disagrees with state", ErrCorrupt, segment.ID)
		}
	}
	return ctx.Err()
}

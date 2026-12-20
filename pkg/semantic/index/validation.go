package index

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func checkSameIndex(
	current storedState,
	candidateID IndexID,
	candidateConfig Config,
	candidatePipeline *PipelineContract,
) error {
	if current.ID != candidateID {
		return ErrIndexIdentityMismatch
	}
	if current.Config != candidateConfig {
		return fmt.Errorf("%w: index settings differ", ErrImmutableConfigMismatch)
	}
	if (current.Pipeline == nil) != (candidatePipeline == nil) {
		return ErrPersistenceModeMismatch
	}
	if current.Pipeline != nil && *current.Pipeline != *candidatePipeline {
		return fmt.Errorf("%w: pipeline settings differ", ErrImmutableConfigMismatch)
	}
	return nil
}

// validateStoredPipeline checks the encoder version and the saved contract.
func validateStoredPipeline(config Config, pipeline *PipelineContract) error {
	if pipeline == nil {
		return nil
	}
	if pipeline.EncodingBehaviorVersion != CurrentEncodingBehaviorVersion {
		return fmt.Errorf("%w: EncodingBehaviorVersion=%d, supported %d", ErrUnsupportedVersion, pipeline.EncodingBehaviorVersion, CurrentEncodingBehaviorVersion)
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
	if err := validateVectorFileSizes(ctx, generation.metadata.indexMetadata, generation.manifest.Segments); err != nil {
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
		return 0, fmt.Errorf("%w: metadata size %d bytes exceeds MaxFileBytes=%d", ErrLimitExceeded, value.MetadataRef.Size, limits.MaxFileBytes)
	}
	estimatedLoadBytes := manifestBytes
	add := func(size, multiplier uint64) bool {
		estimatedFileBytes, ok := binio.CheckedMultiplyUint64(size, multiplier)
		if !ok {
			return false
		}
		estimatedLoadBytes, ok = binio.CheckedAddUint64(estimatedLoadBytes, estimatedFileBytes)
		return ok
	}
	if !add(value.MetadataRef.Size, 16) {
		return 0, fmt.Errorf("%w: metadata load estimate overflows uint64 (MaxLoadBytes=%d)", ErrLimitExceeded, limits.MaxLoadBytes)
	}
	for i, segment := range value.Segments {
		if err := limits.checkVectorFileSize(segment.VectorsFile.Size); err != nil {
			return 0, fmt.Errorf("segment %d: %w", i, err)
		}
		if err := limits.checkGraphFileSize(segment.GraphFile.Size); err != nil {
			return 0, fmt.Errorf("segment %d: %w", i, err)
		}
		if !add(segment.VectorsFile.Size, 4) || !add(segment.GraphFile.Size, 8) {
			return 0, fmt.Errorf("%w: load estimate overflows uint64 at segment %d (MaxLoadBytes=%d)", ErrLimitExceeded, i, limits.MaxLoadBytes)
		}
	}
	if estimatedLoadBytes > limits.MaxLoadBytes {
		return 0, fmt.Errorf("%w: estimated load %d bytes exceeds MaxLoadBytes=%d", ErrLimitExceeded, estimatedLoadBytes, limits.MaxLoadBytes)
	}
	return estimatedLoadBytes, nil
}

func checkLoadScratch(estimatedLoadBytes uint64, dimensions int, limits Limits) error {
	if dimensions < 0 || dimensions > limits.MaxDimensions {
		return fmt.Errorf("%w: dimensions %d outside [0, MaxDimensions=%d]", ErrLimitExceeded, dimensions, limits.MaxDimensions)
	}
	scratchBytes, ok := binio.CheckedMultiplyUint64(uint64(dimensions), 8)
	if !ok {
		return fmt.Errorf("%w: scratch size overflows uint64 for %d dimensions", ErrLimitExceeded, dimensions)
	}
	estimatedLoadBytes, ok = binio.CheckedAddUint64(estimatedLoadBytes, scratchBytes)
	if !ok {
		return fmt.Errorf("%w: load estimate including scratch overflows uint64 (MaxLoadBytes=%d)", ErrLimitExceeded, limits.MaxLoadBytes)
	}
	if estimatedLoadBytes > limits.MaxLoadBytes {
		return fmt.Errorf("%w: estimated load including scratch %d bytes exceeds MaxLoadBytes=%d", ErrLimitExceeded, estimatedLoadBytes, limits.MaxLoadBytes)
	}
	return nil
}

func validateSegmentRefs(refs []manifestcodec.SegmentRef) error {
	for i, ref := range refs {
		if !validSegmentRef(ref) {
			return fmt.Errorf("%w: invalid object reference at manifest position %d", ErrCorrupt, i)
		}
	}
	return nil
}

// This checks SVEC shape metadata
// without opening a file; Open still checks spec, graph binding and topology.
func validateVectorFileSizes(ctx context.Context, metadata indexMetadata, refs []manifestcodec.SegmentRef) error {
	if len(metadata.Segments) != len(refs) {
		return fmt.Errorf("%w: %d segments in metadata, %d in manifest", ErrCorrupt, len(metadata.Segments), len(refs))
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

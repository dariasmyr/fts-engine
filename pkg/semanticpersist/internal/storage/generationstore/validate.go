package generationstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
)

func sstaConfig(limits files.Limits) ssta.Config {
	return ssta.Config{
		Limits:         limits.RecordLimits(),
		MaxVectorBytes: limits.MaxVectorBytes, MaxDimensions: limits.MaxDimensions,
		MaxVectors: limits.MaxVectors, MaxSegments: limits.MaxVectors,
		MaxDocuments: limits.MaxDocuments, MaxChunksPerDocument: limits.MaxChunksPerDocument,
		MaxQueryChunks: limits.MaxQueryChunks,
		MaxK:           limits.MaxK, MaxEfSearch: limits.MaxEfSearch, MaxVisitLimit: limits.MaxVisitLimit,
	}
}

func ValidateMetadata(ctx context.Context, metadata ssta.IndexState) error {
	if err := ValidateIndexMetadata(ctx, metadata); err != nil {
		return err
	}
	return validatePipeline(metadata)
}

func ValidateIndexMetadata(ctx context.Context, metadata ssta.IndexState) error {
	return MapDomainError(index.ValidateMetadata(ctx, metadata.IndexMetadata))
}

func validatePipeline(metadata ssta.IndexState) error {
	if metadata.Pipeline == nil {
		return nil
	}
	if metadata.Pipeline.EncodingBehaviorVersion != service.CurrentEncodingBehaviorVersion {
		return files.ErrUnsupportedVersion
	}
	if err := metadata.Pipeline.ValidateCanonical(metadata.Config); err != nil {
		return fmt.Errorf("%w: pipeline: %w", files.ErrCorrupt, err)
	}
	return nil
}

// MapDomainError classifies validation failures without masking cancellation.
func MapDomainError(err error) error {
	switch {
	case errors.Is(err, index.ErrInvalidSegment), errors.Is(err, index.ErrInvalidConfig),
		errors.Is(err, index.ErrCapacityExceeded), errors.Is(err, index.ErrInternalState):
		return fmt.Errorf("%w: %w", files.ErrCorrupt, err)
	default:
		return err
	}
}

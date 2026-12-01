package semanticpersist

import (
	"context"
	"errors"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func writeAndPublishGeneration(
	ctx context.Context,
	root string,
	metadata index.IndexMetadata,
	segmentIndexes []*hnsw.Index,
	pipeline *service.PipelineConfig,
	expectedCurrentGeneration Generation,
	cfg storage.Settings,
) (Generation, error) {
	if ctx == nil {
		return Generation{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	if root == "" {
		return Generation{}, ErrCorrupt
	}

	// Validate and encode the detached domain state before acquiring filesystem
	// resources.
	sstaBytes, sstaRef, err := validateAndEncodeIndexMetadata(ctx, metadata, segmentIndexes, pipeline, cfg.Limits)
	if err != nil {
		return Generation{}, err
	}
	if expectedCurrentGeneration.ID != 0 {
		if _, err := os.Lstat(root); errors.Is(err, os.ErrNotExist) {
			return Generation{}, ErrStaleGeneration
		} else if err != nil {
			return Generation{}, err
		}
	}

	return storage.WithOperationResult(root, storage.Prepare, cfg, func(operation *storage.Operation) (Generation, error) {
		current, err := operation.ReadCurrentGeneration(ctx)
		hasCurrent := err == nil
		if err != nil && !errors.Is(err, ErrCurrentMissing) {
			return Generation{}, err
		}
		if hasCurrent {
			if err := index.ValidateMetadata(ctx, current.Metadata.IndexMetadata); err != nil {
				return Generation{}, storage.MapDomainError(err)
			}
		}
		if current.ID != expectedCurrentGeneration.ID {
			return Generation{}, ErrStaleGeneration
		}
		if hasCurrent {
			if err := checkSameIndex(current.Metadata, metadata.ID, metadata.Config, pipeline); err != nil {
				return Generation{}, err
			}
		}

		if err := operation.SyncLayout(); err != nil {
			return Generation{}, err
		}

		nextID, err := operation.NextGenerationID()
		if err != nil {
			return Generation{}, err
		}
		segmentRefs := make([]generationformat.SegmentRef, len(segmentIndexes))
		for i, graph := range segmentIndexes {
			ref, err := operation.PutSegment(ctx, graph)
			if err != nil {
				return Generation{}, err
			}
			segmentRefs[i] = ref
		}
		manifestRef, err := operation.InstallGeneration(
			ctx, nextID, sstaBytes, sstaRef, metadata, segmentRefs,
		)
		if err != nil {
			return Generation{}, err
		}
		if err := operation.PublishCurrent(ctx, generationformat.Head{
			GenerationID: nextID,
			ManifestHash: manifestRef.SHA256,
		}); err != nil {
			return Generation{}, err
		}
		return Generation{ID: nextID}, nil
	})
}

// validateAndEncodeIndexMetadata checks the metadata and corresponding segments
// before encoding index-metadata.bin. It does not write any files.
func validateAndEncodeIndexMetadata(
	ctx context.Context,
	metadata index.IndexMetadata,
	segmentIndexes []*hnsw.Index,
	pipeline *service.PipelineConfig,
	limits storage.Limits,
) ([]byte, format.FileRef, error) {
	record := ssta.IndexMetadata{IndexMetadata: metadata, Pipeline: pipeline}
	// Check the domain even for a candidate supplied directly to the private
	// write helper. The SSTA codec enforces separate external budgets.
	if err := index.ValidateMetadata(ctx, metadata); err != nil {
		return nil, format.FileRef{}, storage.MapDomainError(err)
	}
	if err := storage.ValidateStoredPipeline(metadata.Config, pipeline); err != nil {
		return nil, format.FileRef{}, err
	}
	if len(segmentIndexes) != len(metadata.Segments) {
		return nil, format.FileRef{}, storage.MapDomainError(index.ErrInvalidSegment)
	}
	for i, graph := range segmentIndexes {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, format.FileRef{}, err
		}
		if err := index.ValidateSegmentCompatibility(graph, metadata.Config, len(metadata.Segments[i].Rows)); err != nil {
			return nil, format.FileRef{}, storage.MapDomainError(err)
		}
		if err := storage.ValidateSegmentLimits(graph, limits); err != nil {
			return nil, format.FileRef{}, err
		}
	}
	data, ref, err := ssta.EncodeState(record, limits.StateConfig())
	return data, ref, storage.MapFormatError(err)
}

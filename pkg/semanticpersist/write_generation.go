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
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/generationstore"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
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
	cfg storagefiles.Settings,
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

	return storage.WithOperationResult(root, storage.Prepare, func(operation *storage.Operation) (Generation, error) {
		l := operation.Layout
		current, err := storage.OpenCurrentGeneration(ctx, l, cfg)
		hasCurrent := err == nil
		if errors.Is(err, ErrCurrentMissing) {
			err = nil
		} else if err != nil {
			return Generation{}, err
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

		nextID, err := generationstore.NextID(l)
		if err != nil {
			return Generation{}, err
		}
		segmentRefs, err := storeSegments(ctx, segment.New(l, cfg), segmentIndexes)
		if err != nil {
			return Generation{}, err
		}
		manifestRef, err := generationstore.New(l, cfg).Write(
			ctx, nextID, sstaBytes, sstaRef, metadata, segmentRefs,
		)
		if err != nil {
			return Generation{}, err
		}
		if err := storage.NewCurrentFile(l, cfg).Publish(ctx, generationformat.Head{
			GenerationID: nextID,
			ManifestHash: manifestRef.SHA256,
		}); err != nil {
			return Generation{}, err
		}
		operation.MarkPublished()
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
	limits storagefiles.Limits,
) ([]byte, format.FileRef, error) {
	record := ssta.IndexState{IndexMetadata: metadata, Pipeline: pipeline}
	// Check the domain even for a candidate supplied directly to the private
	// write helper. The SSTA codec enforces separate external budgets.
	if err := index.ValidateMetadata(ctx, metadata); err != nil {
		return nil, format.FileRef{}, storagefiles.MapDomainError(err)
	}
	if err := storagefiles.ValidateStoredPipeline(metadata.Config, pipeline); err != nil {
		return nil, format.FileRef{}, err
	}
	if len(segmentIndexes) != len(metadata.Segments) {
		return nil, format.FileRef{}, storagefiles.MapDomainError(index.ErrInvalidSegment)
	}
	for i, graph := range segmentIndexes {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, format.FileRef{}, err
		}
		if err := index.ValidateSegmentCompatibility(graph, metadata.Config, len(metadata.Segments[i].Rows)); err != nil {
			return nil, format.FileRef{}, storagefiles.MapDomainError(err)
		}
		if err := segment.ValidateLimits(graph, limits); err != nil {
			return nil, format.FileRef{}, err
		}
	}
	data, ref, err := ssta.EncodeState(record, limits.StateConfig())
	return data, ref, storagefiles.MapFormatError(err)
}

func storeSegments(
	ctx context.Context,
	segments segment.Store,
	segmentIndexes []*hnsw.Index,
) ([]generationformat.SegmentRef, error) {
	segmentRefs := make([]generationformat.SegmentRef, len(segmentIndexes))
	for i, graph := range segmentIndexes {
		ref, err := segments.Put(ctx, graph)
		if err != nil {
			return nil, err
		}
		segmentRefs[i] = ref
	}

	return segmentRefs, nil
}

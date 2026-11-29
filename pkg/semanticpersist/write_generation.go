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
		segmentRefs, err := storeSegments(ctx, segment.New(l, cfg), metadata.Segments, segmentIndexes, current)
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
	metadata []index.SegmentMetadata,
	segmentIndexes []*hnsw.Index,
	current generationstore.Descriptor,
) ([]generationformat.SegmentRef, error) {
	// IDs select candidates from CURRENT, never prove that their bytes match.
	var candidates map[index.SegmentID]int
	if len(current.Metadata.Segments) != 0 {
		candidates = make(map[index.SegmentID]int, len(current.Metadata.Segments))
		for i, saved := range current.Metadata.Segments {
			candidates[saved.ID] = i
		}
	}
	segmentRefs := make([]generationformat.SegmentRef, len(metadata))
	reused := false
	for i, saved := range metadata {
		if ordinal, ok := candidates[saved.ID]; ok {
			ref := current.Manifest.Segments[ordinal]
			if segment.MatchesFiles(segmentIndexes[i], ref) {
				if err := segments.Verify(ctx, ref); err != nil {
					return nil, err
				}
				segmentRefs[i] = ref
				reused = true
				continue
			}
		}
		ref, err := segments.Put(ctx, segmentIndexes[i])
		if err != nil {
			return nil, err
		}
		segmentRefs[i] = ref
	}
	if reused {
		if err := segments.SyncReused(ctx); err != nil {
			return nil, err
		}
	}

	return segmentRefs, nil
}

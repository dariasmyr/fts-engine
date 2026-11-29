package semanticpersist

import (
	"context"
	"errors"
	"os"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/generationstore"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// ExportTo writes the committed index to dir as a new generation. It rejects
// pending mutations and requires ExpectedGeneration to match CURRENT.
func ExportTo(
	ctx context.Context,
	dir string,
	index *index.Index,
	options ExportOptions,
) (Generation, error) {
	cfg, err := exportSettings(options, index)
	if err != nil {
		return Generation{}, err
	}
	generationID, err := exportCommitted(
		ctx,
		dir,
		index.CommittedData,
		options.Pipeline,
		options.ExpectedGeneration.ID,
		cfg,
	)
	return Generation{ID: generationID}, err
}

// CommitAndExportTo prepares the pending revision, writes it to dir using
// optimistic generation matching, and only then makes it searchable. Mutations are blocked
// during the operation; searches continue against the previous committed view.
// A failure before CURRENT replacement leaves the batch pending for retry.
func CommitAndExportTo(
	ctx context.Context,
	dir string,
	index *index.Index,
	options ExportOptions,
) (Generation, error) {
	cfg, err := exportSettings(options, index)
	if err != nil {
		return Generation{}, err
	}
	generationID, err := commitAndExport(
		ctx,
		dir,
		index.CommitWithExport,
		options.Pipeline,
		options.ExpectedGeneration.ID,
		cfg,
	)
	return Generation{ID: generationID}, err
}

func exportSettings(options ExportOptions, index *index.Index) (storage.Settings, error) {
	if options.ExpectedGeneration == nil {
		return storage.Settings{}, ErrExpectedGenerationRequired
	}
	cfg, err := storage.NewSettings(storage.Limits(options.Limits))
	if err != nil {
		return storage.Settings{}, err
	}
	if index == nil {
		return storage.Settings{}, ErrCorrupt
	}
	return cfg, nil
}

func commitAndExport(
	ctx context.Context,
	root string,
	commit func(context.Context, func(index.IndexMetadata, []*hnsw.Index) error) error,
	pipeline *service.PipelineConfig,
	expectedGenerationID uint64,
	cfg storage.Settings,
) (uint64, error) {
	if ctx == nil {
		return 0, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if root == "" || commit == nil {
		return 0, ErrCorrupt
	}

	var generationID uint64
	var writeErr error
	err := commit(ctx, func(metadata index.IndexMetadata, segmentIndexes []*hnsw.Index) error {
		generationID, writeErr = writeRevision(
			ctx,
			root,
			metadata,
			segmentIndexes,
			pipeline,
			expectedGenerationID,
			cfg,
		)
		if errors.Is(writeErr, ErrIndeterminate) {
			// State transition boundary: CURRENT may already reference the candidate,
			// so the matching in-memory view must be published before returning.
			return nil
		}
		return writeErr
	})
	if err != nil {
		return generationID, err
	}
	return generationID, writeErr
}

func exportCommitted(
	ctx context.Context,
	root string,
	export func(context.Context) (index.IndexMetadata, []*hnsw.Index, error),
	pipeline *service.PipelineConfig,
	expectedGenerationID uint64,
	cfg storage.Settings,
) (uint64, error) {
	if ctx == nil {
		return 0, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if root == "" || export == nil {
		return 0, ErrCorrupt
	}
	metadata, segmentIndexes, err := export(ctx)
	if err != nil {
		return 0, err
	}
	return writeRevision(ctx, root, metadata, segmentIndexes, pipeline, expectedGenerationID, cfg)
}

func writeRevision(
	ctx context.Context,
	root string,
	metadata index.IndexMetadata,
	segmentIndexes []*hnsw.Index,
	pipeline *service.PipelineConfig,
	expectedGenerationID uint64,
	cfg storage.Settings,
) (uint64, error) {
	if ctx == nil {
		return 0, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if root == "" {
		return 0, ErrCorrupt
	}

	// Validation boundary: validate and encode the detached domain state before
	// acquiring filesystem resources. The borrowed metadata stays within ExportTo.
	sstaBytes, sstaRef, err := prepareRevision(ctx, metadata, segmentIndexes, pipeline, cfg.Limits)
	if err != nil {
		return 0, err
	}
	if expectedGenerationID != 0 {
		if _, err := os.Lstat(root); errors.Is(err, os.ErrNotExist) {
			return 0, ErrStaleGeneration
		} else if err != nil {
			return 0, err
		}
	}

	return storage.WithOperationResult(root, storage.Prepare, func(operation *storage.Operation) (uint64, error) {
		l := operation.Layout
		current, err := storage.OpenCurrentGeneration(ctx, l, cfg)
		hasCurrent := err == nil
		if errors.Is(err, ErrCurrentMissing) {
			err = nil
		} else if err != nil {
			return 0, err
		}
		if current.ID != expectedGenerationID {
			return 0, ErrStaleGeneration
		}
		if hasCurrent {
			if err := checkSameIndex(current.Metadata, metadata.ID, metadata.Config, pipeline); err != nil {
				return 0, err
			}
		}

		if err := operation.SyncLayout(); err != nil {
			return 0, err
		}

		reusable := reusableSegments(current, hasCurrent)
		nextID, err := generationstore.NextID(l)
		if err != nil {
			return 0, err
		}
		segmentRefs, err := storeSegments(ctx, segment.New(l, cfg), metadata.Segments, segmentIndexes, reusable)
		if err != nil {
			return 0, err
		}
		manifestRef, err := generationstore.New(l, cfg).Write(
			ctx, nextID, sstaBytes, sstaRef, metadata, segmentRefs,
		)
		if err != nil {
			return 0, err
		}
		if err := storage.NewCurrentFile(l, cfg).Publish(ctx, generationformat.Head{
			GenerationID: nextID,
			ManifestHash: manifestRef.SHA256,
		}); err != nil {
			return 0, err
		}
		operation.MarkPublished()
		return nextID, nil
	})
}

func reusableSegments(
	persisted generationstore.Descriptor,
	hasCurrent bool,
) map[index.SegmentID]generationformat.SegmentRef {
	if !hasCurrent {
		return nil
	}
	reusable := make(map[index.SegmentID]generationformat.SegmentRef, len(persisted.Metadata.Segments))
	for i, segment := range persisted.Metadata.Segments {
		reusable[segment.ID] = persisted.Manifest.Segments[i]
	}
	return reusable
}

func storeSegments(
	ctx context.Context,
	segments segment.Store,
	metadata []index.SegmentMetadata,
	segmentIndexes []*hnsw.Index,
	reusable map[index.SegmentID]generationformat.SegmentRef,
) ([]generationformat.SegmentRef, error) {
	segmentRefs := make([]generationformat.SegmentRef, len(metadata))
	reused := false
	for i, segment := range metadata {
		if ref, ok := reusable[segment.ID]; ok {
			if err := segments.Verify(ctx, ref); err != nil {
				return nil, err
			}
			segmentRefs[i] = ref
			reused = true
			continue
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

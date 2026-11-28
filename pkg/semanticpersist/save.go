package semanticpersist

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type generationWriter struct {
	layout   layout
	reusable map[semantic.SegmentID]generationformat.SegmentRef
}

// Save persists one committed index generation using optimistic generation
// matching. The filesystem lock is held only for this operation.
func Save(
	ctx context.Context,
	root string,
	index *semantic.Index,
	options SaveOptions,
) (Generation, error) {
	if options.ExpectedGeneration == nil {
		return Generation{}, ErrExpectedGenerationRequired
	}
	cfg, err := newSettings(options.Limits)
	if err != nil {
		return Generation{}, err
	}
	if index == nil {
		return Generation{}, ErrCorrupt
	}
	generationID, err := save(
		ctx,
		root,
		index.ExportState,
		nil,
		options.ExpectedGeneration.ID,
		cfg,
	)
	return Generation{ID: generationID}, err
}

// SaveService persists one committed model-backed service generation. The
// saved pipeline config is restored by LoadService and cannot be replaced by
// the caller during loading.
func SaveService(
	ctx context.Context,
	root string,
	semanticService *service.Service,
	options SaveOptions,
) (Generation, error) {
	if options.ExpectedGeneration == nil {
		return Generation{}, ErrExpectedGenerationRequired
	}
	pipeline, err := persistedPipeline(semanticService)
	if err != nil {
		return Generation{}, err
	}
	cfg, err := newSettings(options.Limits)
	if err != nil {
		return Generation{}, err
	}
	generationID, err := save(
		ctx,
		root,
		semanticService.ExportState,
		&pipeline,
		options.ExpectedGeneration.ID,
		cfg,
	)
	return Generation{ID: generationID}, err
}

// CommitAndSave prepares the pending revision, persists it using optimistic
// generation matching, and only then makes it searchable. Mutations are blocked
// during the operation; searches continue against the previous committed view.
// A failure before CURRENT replacement leaves the batch pending for retry.
func CommitAndSave(
	ctx context.Context,
	root string,
	index *semantic.Index,
	options SaveOptions,
) (Generation, error) {
	if options.ExpectedGeneration == nil {
		return Generation{}, ErrExpectedGenerationRequired
	}
	cfg, err := newSettings(options.Limits)
	if err != nil {
		return Generation{}, err
	}
	if index == nil {
		return Generation{}, ErrCorrupt
	}
	generationID, err := commitAndSave(
		ctx,
		root,
		index.CommitWithState,
		nil,
		options.ExpectedGeneration.ID,
		cfg,
	)
	return Generation{ID: generationID}, err
}

// CommitAndSaveService atomically commits and persists a model-backed service,
// including the immutable pipeline config required by LoadService.
func CommitAndSaveService(
	ctx context.Context,
	root string,
	semanticService *service.Service,
	options SaveOptions,
) (Generation, error) {
	if options.ExpectedGeneration == nil {
		return Generation{}, ErrExpectedGenerationRequired
	}
	pipeline, err := persistedPipeline(semanticService)
	if err != nil {
		return Generation{}, err
	}
	cfg, err := newSettings(options.Limits)
	if err != nil {
		return Generation{}, err
	}
	generationID, err := commitAndSave(
		ctx, root, semanticService.CommitWithState, &pipeline,
		options.ExpectedGeneration.ID, cfg,
	)
	return Generation{ID: generationID}, err
}

func persistedPipeline(semanticService *service.Service) (service.PipelineConfig, error) {
	if semanticService == nil {
		return service.PipelineConfig{}, ErrCorrupt
	}
	config, ok := semanticService.Config()
	if !ok {
		return service.PipelineConfig{}, service.ErrModelServiceUnavailable
	}
	return config.Pipeline, nil
}

func commitAndSave(
	ctx context.Context,
	root string,
	commit func(context.Context, func(*semantic.CommittedIndexState) error) error,
	pipeline *service.PipelineConfig,
	expectedGenerationID uint64,
	cfg settings,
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
	var saveErr error
	err := commit(ctx, func(committed *semantic.CommittedIndexState) error {
		generationID, saveErr = saveCommittedState(
			ctx,
			root,
			committed,
			pipeline,
			expectedGenerationID,
			cfg,
		)
		if errors.Is(saveErr, ErrIndeterminate) {
			// State transition boundary: CURRENT may already reference the candidate,
			// so the matching in-memory view must be published before returning.
			return nil
		}
		return saveErr
	})
	if err != nil {
		return generationID, err
	}
	return generationID, saveErr
}

func save(
	ctx context.Context,
	root string,
	export func(context.Context) (*semantic.CommittedIndexState, error),
	pipeline *service.PipelineConfig,
	expectedGenerationID uint64,
	cfg settings,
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
	committed, err := export(ctx)
	if err != nil {
		return 0, err
	}
	return saveCommittedState(ctx, root, committed, pipeline, expectedGenerationID, cfg)
}

func saveCommittedState(
	ctx context.Context,
	root string,
	committed *semantic.CommittedIndexState,
	pipeline *service.PipelineConfig,
	expectedGenerationID uint64,
	cfg settings,
) (uint64, error) {
	if ctx == nil {
		return 0, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if root == "" || committed == nil {
		return 0, ErrCorrupt
	}

	// Validation boundary: validate and encode the detached domain state before
	// acquiring filesystem resources. The wire DTO does not escape this call.
	stateData, stateRef, err := encodeCommittedState(ctx, committed, pipeline, cfg.limits)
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

	return withStorageOperationResult(root, operationLayoutPrepare, func(operation *storageOperation) (uint64, error) {
		l := operation.layout
		head, current, hasCurrent, err := operation.openCurrentGeneration(ctx, cfg)
		if err != nil {
			return 0, err
		}
		currentID := uint64(0)
		if hasCurrent {
			currentID = head.GenerationID
		}
		if currentID != expectedGenerationID {
			return 0, ErrStaleGeneration
		}
		if hasCurrent {
			if err := validateCommittedLineage(current.state, committed, pipeline); err != nil {
				return 0, err
			}
		}

		for _, path := range []string{l.segments, l.objects, l.generations, l.root} {
			if err := persistfs.SyncDirectory(path); err != nil {
				return 0, err
			}
		}
		if operation.rootCreated {
			if err := persistfs.SyncDirectory(filepath.Dir(l.root)); err != nil {
				return 0, err
			}
		}

		reusable := reusableSegments(current, hasCurrent)
		nextID, err := nextGenerationID(l)
		if err != nil {
			return 0, err
		}
		writer := generationWriter{layout: l, reusable: reusable}
		generationID, err := writer.write(ctx, committed, stateData, stateRef, nextID, cfg)
		if err != nil {
			return 0, err
		}
		operation.markPublishedToStorage()
		return generationID, nil
	})
}

func readCurrent(
	ctx context.Context,
	l layout,
	cfg settings,
) (generationformat.Head, bool, error) {
	head, err := newCurrentFile(l, cfg).read(ctx)
	if errors.Is(err, ErrCurrentMissing) {
		return generationformat.Head{}, false, nil
	}
	if err != nil {
		return generationformat.Head{}, false, err
	}
	return head, true, nil
}

func reusableSegments(
	persisted persistedGeneration,
	hasCurrent bool,
) map[semantic.SegmentID]generationformat.SegmentRef {
	if !hasCurrent {
		return nil
	}
	reusable := make(map[semantic.SegmentID]generationformat.SegmentRef, len(persisted.state.Segments))
	for i, segment := range persisted.state.Segments {
		reusable[semantic.SegmentID(segment.ID)] = persisted.manifest.Segments[i]
	}
	return reusable
}

func nextGenerationID(l layout) (uint64, error) {
	entries, err := os.ReadDir(l.generations)
	if err != nil {
		return 0, err
	}
	var latest uint64
	for _, entry := range entries {
		if id, ok := parseGenerationName(entry.Name()); ok {
			latest = max(latest, id)
		}
	}
	if latest == math.MaxUint64 {
		return 0, ErrGenerationExhausted
	}
	return latest + 1, nil
}

func (w *generationWriter) write(
	ctx context.Context,
	committed *semantic.CommittedIndexState,
	stateData []byte,
	stateRef generationformat.FileRef,
	nextID uint64,
	cfg settings,
) (uint64, error) {
	segments := newSegmentStore(w.layout, cfg)
	if committed == nil {
		return 0, ErrCorrupt
	}
	indexConfig := committed.Config
	segmentRefs := make([]generationformat.SegmentRef, len(committed.Segments))
	reused := false
	for i, segment := range committed.Segments {
		if ref, ok := w.reusable[segment.ID]; ok {
			if err := segments.verify(ref); err != nil {
				return 0, err
			}
			segmentRefs[i] = ref
			reused = true
			continue
		}
		ref, err := segments.put(
			ctx,
			segment.Index,
			indexConfig.Operational.Search.MaxCandidateChunks,
		)
		if err != nil {
			return 0, err
		}
		segmentRefs[i] = ref
	}
	if reused {
		if err := cfg.checkpoints.before(ctx, checkpointSyncReusedSegments); err != nil {
			return 0, err
		}
		if err := persistfs.SyncDirectory(w.layout.segments); err != nil {
			return 0, err
		}
		if err := cfg.checkpoints.after(checkpointSyncReusedSegments); err != nil {
			return 0, err
		}
	}

	manifestRef, err := newGenerationFiles(w.layout, cfg).write(
		ctx,
		nextID,
		stateData,
		stateRef,
		indexConfig.Dimensions,
		len(committed.Segments),
		segmentRefs,
	)
	if err != nil {
		return 0, err
	}
	err = newCurrentFile(w.layout, cfg).publishToStorage(ctx, generationformat.Head{
		GenerationID: nextID,
		ManifestHash: manifestRef.SHA256,
	})
	if err != nil {
		return 0, err
	}
	return nextID, nil
}

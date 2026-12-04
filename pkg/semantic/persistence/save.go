package persistence

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/currentcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Save writes the committed index to dir as a new generation. It rejects
// pending mutations and requires ExpectedCurrentGeneration to match CURRENT.
func Save(
	ctx context.Context,
	dir string,
	index *index.Index,
	options SaveOptions,
) (Generation, error) {
	cfg, err := saveSettings(options)
	if err != nil {
		return Generation{}, err
	}
	if index == nil {
		return Generation{}, ErrCorrupt
	}
	if options.Pipeline != nil {
		pipeline := *options.Pipeline
		options.Pipeline = &pipeline
	}
	return saveCommitted(
		ctx,
		dir,
		index.Snapshot,
		options.Pipeline,
		*options.ExpectedCurrentGeneration,
		cfg,
	)
}

// CommitAndSave prepares an index snapshot with pending changes, writes it to dir using
// optimistic generation matching, and only then makes it searchable. Mutations are blocked
// during the operation; searches continue against the previous committed view.
// A failure before CURRENT replacement leaves the batch pending for retry.
func CommitAndSave(
	ctx context.Context,
	dir string,
	index *index.Index,
	options SaveOptions,
) (Generation, error) {
	cfg, err := saveSettings(options)
	if err != nil {
		return Generation{}, err
	}
	if index == nil {
		return Generation{}, ErrCorrupt
	}
	if options.Pipeline != nil {
		pipeline := *options.Pipeline
		options.Pipeline = &pipeline
	}
	return commitAndSave(
		ctx,
		dir,
		index.Commit,
		options.Pipeline,
		*options.ExpectedCurrentGeneration,
		cfg,
	)
}

// SaveService writes a committed model-backed service using its own
// pipeline. It rejects pending mutations and caller-supplied pipelines.
func SaveService(ctx context.Context, dir string, svc *service.Service, options SaveOptions) (Generation, error) {
	cfg, pipeline, err := serviceSaveSettings(svc, options)
	if err != nil {
		return Generation{}, err
	}
	return saveCommitted(ctx, dir, svc.Snapshot, &pipeline, *options.ExpectedCurrentGeneration, cfg)
}

// CommitAndSaveService durably commits a model-backed service using its
// own pipeline and the same publication guarantees as CommitAndSave.
func CommitAndSaveService(ctx context.Context, dir string, svc *service.Service, options SaveOptions) (Generation, error) {
	cfg, pipeline, err := serviceSaveSettings(svc, options)
	if err != nil {
		return Generation{}, err
	}
	return commitAndSave(ctx, dir, svc.Commit, &pipeline, *options.ExpectedCurrentGeneration, cfg)
}

func serviceSaveSettings(svc *service.Service, options SaveOptions) (settings, service.PipelineConfig, error) {
	cfg, err := saveSettings(options)
	if err != nil {
		return settings{}, service.PipelineConfig{}, err
	}
	if svc == nil {
		return settings{}, service.PipelineConfig{}, ErrCorrupt
	}
	contract, ok := svc.Config()
	if !ok {
		return settings{}, service.PipelineConfig{}, service.ErrModelServiceUnavailable
	}
	if options.Pipeline != nil {
		return settings{}, service.PipelineConfig{}, fmt.Errorf("%w: a service save uses its own pipeline", ErrImmutableConfigMismatch)
	}
	return cfg, contract.Pipeline, nil
}

func saveSettings(options SaveOptions) (settings, error) {
	if options.ExpectedCurrentGeneration == nil {
		return settings{}, ErrExpectedGenerationRequired
	}
	cfg, err := newSettings(options.Limits)
	cfg.reuse = options.Reuse
	return cfg, err
}

func commitAndSave(
	ctx context.Context,
	root string,
	commit func(context.Context, ...index.BeforePublish) error,
	pipeline *service.PipelineConfig,
	expectedCurrentGeneration Generation,
	cfg settings,
) (Generation, error) {
	if ctx == nil {
		return Generation{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	if root == "" || commit == nil {
		return Generation{}, ErrCorrupt
	}
	var generation Generation
	var writeErr error
	err := commit(ctx, func(snapshot index.Snapshot) error {
		generation, writeErr = writeAndPublishGeneration(
			ctx,
			root,
			snapshot,
			pipeline,
			expectedCurrentGeneration,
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
		return generation, err
	}
	return generation, writeErr
}

func saveCommitted(
	ctx context.Context,
	root string,
	takeSnapshot func(context.Context) (index.Snapshot, error),
	pipeline *service.PipelineConfig,
	expectedCurrentGeneration Generation,
	cfg settings,
) (Generation, error) {
	if ctx == nil {
		return Generation{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	if root == "" || takeSnapshot == nil {
		return Generation{}, ErrCorrupt
	}
	snapshot, err := takeSnapshot(ctx)
	if err != nil {
		return Generation{}, err
	}
	return writeAndPublishGeneration(ctx, root, snapshot, pipeline, expectedCurrentGeneration, cfg)
}

func writeAndPublishGeneration(
	ctx context.Context,
	root string,
	snapshot index.Snapshot,
	pipeline *service.PipelineConfig,
	expectedCurrentGeneration Generation,
	cfg settings,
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

	// Validate the detached domain state before acquiring filesystem resources.
	state, err := prepareIndexMetadata(ctx, snapshot, pipeline, cfg.limits)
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

	var proof *generationProof
	generation, err := withOperationResult(root, prepareLayout, cfg, func(operation *operation) (Generation, error) {
		current, err := operation.readCurrentGeneration(ctx)
		hasCurrent := err == nil
		if err != nil && !errors.Is(err, ErrCurrentMissing) {
			return Generation{}, err
		}
		if hasCurrent {
			if err := index.ValidateMetadata(ctx, current.metadata.IndexMetadata); err != nil {
				return Generation{}, mapDomainError(err)
			}
		}
		if current.id != expectedCurrentGeneration.ID {
			return Generation{}, ErrStaleGeneration
		}
		if hasCurrent {
			if err := checkSameIndex(current.metadata, snapshot.Revision.ID, snapshot.Revision.Config, pipeline); err != nil {
				return Generation{}, err
			}
		}

		if err := operation.syncLayout(); err != nil {
			return Generation{}, err
		}

		nextID, err := operation.nextGenerationID()
		if err != nil {
			return Generation{}, err
		}
		// Segment order follows vector IDs, not necessarily segment IDs. This
		// operation-local lookup only selects candidates; putSegment proves identity.
		currentRefs := make(map[index.SegmentID]int, len(current.metadata.Segments))
		for i, segment := range current.metadata.Segments {
			if err := contextcheck.PeriodicError(ctx, i); err != nil {
				return Generation{}, err
			}
			currentRefs[segment.ID] = i
		}
		segmentRefs := make([]manifestcodec.SegmentRef, len(snapshot.Segments))
		proof = cfg.reuse.begin(root, snapshot.Revision.ID)
		previous := cfg.reuse.previous(proof, current)
		for i, segment := range snapshot.Segments {
			var candidate manifestcodec.SegmentRef
			if position, ok := currentRefs[segment.ID]; ok {
				candidate = current.manifest.Segments[position]
			}
			known := previous.matches(segment.ID, segment.Index, candidate)
			ref, err := operation.putSegment(ctx, segment.Index, candidate, known)
			if err != nil {
				return Generation{}, err
			}
			segmentRefs[i] = ref
			proof.remember(segment.ID, segment.Index, ref)
		}
		manifestRef, err := operation.installGeneration(ctx, nextID, state, segmentRefs)
		if err != nil {
			return Generation{}, err
		}
		if err := operation.publishCurrent(ctx, currentcodec.Current{
			GenerationID: nextID,
			ManifestHash: manifestRef.SHA256,
		}); err != nil {
			return Generation{}, err
		}
		if proof != nil {
			proof.manifest = manifestRef
		}
		return Generation{ID: nextID}, nil
	})
	cfg.reuse.finish(proof, err)
	return generation, err
}

// prepareIndexMetadata checks the metadata and corresponding segments and
// computes the SSTA record size without encoding the record or writing files.
func prepareIndexMetadata(
	ctx context.Context,
	snapshot index.Snapshot,
	pipeline *service.PipelineConfig,
	limits Limits,
) (statecodec.PreparedState, error) {
	metadata := snapshot.Metadata()
	record := statecodec.IndexMetadata{IndexMetadata: metadata, Pipeline: pipeline}
	// Check the domain even for a candidate supplied directly to the private
	// write helper. The SSTA codec enforces separate external budgets.
	if err := index.ValidateMetadata(ctx, metadata); err != nil {
		return statecodec.PreparedState{}, mapDomainError(err)
	}
	if err := validateStoredPipeline(metadata.Config, pipeline); err != nil {
		return statecodec.PreparedState{}, err
	}
	for i, segment := range snapshot.Segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return statecodec.PreparedState{}, err
		}
		if err := index.ValidateSegmentCompatibility(segment.Index, metadata.Config, len(segment.Rows)); err != nil {
			return statecodec.PreparedState{}, mapDomainError(err)
		}
		if err := validateSegmentLimits(segment.Index, limits); err != nil {
			return statecodec.PreparedState{}, err
		}
	}
	state, err := statecodec.PrepareState(record, limits.stateConfig())
	return state, mapFormatError(err)
}

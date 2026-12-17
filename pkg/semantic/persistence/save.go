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

// Save writes the committed index to dst as a new generation. It rejects
// pending mutations and requires ExpectedCurrentGeneration to match CURRENT.
func Save(
	ctx context.Context,
	dst string,
	idx *index.Index,
	options SaveOptions,
) (Generation, error) {
	cfg, err := saveSettings(options)
	if err != nil {
		return Generation{}, err
	}
	if idx == nil {
		return Generation{}, ErrCorrupt
	}
	if options.Pipeline != nil {
		pipeline := *options.Pipeline
		options.Pipeline = &pipeline
	}
	if dst == "" {
		return Generation{}, ErrCorrupt
	}
	expected := *options.ExpectedCurrentGeneration
	snapshot, err := idx.Snapshot(ctx)
	if err != nil {
		return Generation{}, err
	}
	return saveSnapshot(ctx, dst, snapshot, options.Pipeline, expected, cfg)
}

// CommitAndSave prepares an index snapshot with pending changes, writes it to dst using
// optimistic generation matching, and only then makes it searchable. Mutations are blocked
// during the operation; searches continue against the previous committed view.
// A failure before CURRENT replacement leaves the batch pending for retry.
func CommitAndSave(
	ctx context.Context,
	dst string,
	idx *index.Index,
	options SaveOptions,
) (Generation, error) {
	cfg, err := saveSettings(options)
	if err != nil {
		return Generation{}, err
	}
	if idx == nil {
		return Generation{}, ErrCorrupt
	}
	if options.Pipeline != nil {
		pipeline := *options.Pipeline
		options.Pipeline = &pipeline
	}
	if dst == "" {
		return Generation{}, ErrCorrupt
	}
	expected := *options.ExpectedCurrentGeneration
	var saved saveResult
	err = idx.Commit(ctx, saved.beforePublish(ctx, dst, options.Pipeline, expected, &cfg))
	return saved.result(err)
}

// SaveService writes a committed model-backed service using its own
// pipeline. It rejects pending mutations and caller-supplied pipelines.
func SaveService(ctx context.Context, dst string, svc *service.Service, options SaveOptions) (Generation, error) {
	cfg, pipeline, err := serviceSaveSettings(svc, options)
	if err != nil {
		return Generation{}, err
	}
	if dst == "" {
		return Generation{}, ErrCorrupt
	}
	expected := *options.ExpectedCurrentGeneration
	snapshot, err := svc.Snapshot(ctx)
	if err != nil {
		return Generation{}, err
	}
	return saveSnapshot(ctx, dst, snapshot, &pipeline, expected, cfg)
}

// CommitAndSaveService durably commits a model-backed service using its
// own pipeline and the same publication guarantees as CommitAndSave.
func CommitAndSaveService(ctx context.Context, dst string, svc *service.Service, options SaveOptions) (Generation, error) {
	cfg, pipeline, err := serviceSaveSettings(svc, options)
	if err != nil {
		return Generation{}, err
	}
	if dst == "" {
		return Generation{}, ErrCorrupt
	}
	expected := *options.ExpectedCurrentGeneration
	var saved saveResult
	err = svc.Commit(ctx, saved.beforePublish(ctx, dst, &pipeline, expected, &cfg))
	return saved.result(err)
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

// saveResult retains the disk outcome across a synchronous publication callback.
// Its zero value is also the result of a policy skip (no callback).
type saveResult struct {
	generation Generation
	err        error
}

func (s *saveResult) beforePublish(ctx context.Context, dst string, pipeline *service.PipelineConfig, expected Generation, cfg *settings) index.BeforePublish {
	return func(snapshot index.Snapshot) error {
		s.generation, s.err = saveSnapshot(ctx, dst, snapshot, pipeline, expected, *cfg)
		// CURRENT may reference this snapshot. Accept it in RAM, but report the disk error.
		if errors.Is(s.err, ErrIndeterminate) {
			return nil
		}
		return s.err
	}
}

func (s saveResult) result(publicationErr error) (Generation, error) {
	if publicationErr != nil {
		return Generation{}, publicationErr
	}
	return s.generation, s.err
}

func saveSnapshot(
	ctx context.Context,
	dst string,
	snapshot index.Snapshot,
	pipeline *service.PipelineConfig,
	expectedCurrentGeneration Generation,
	cfg settings,
) (Generation, error) {
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}

	// Validate the detached domain state before acquiring filesystem resources.
	state, err := prepareState(ctx, snapshot, pipeline, cfg.limits)
	if err != nil {
		return Generation{}, err
	}
	if expectedCurrentGeneration.ID != 0 {
		if _, err := os.Lstat(dst); errors.Is(err, os.ErrNotExist) {
			return Generation{}, ErrStaleGeneration
		} else if err != nil {
			return Generation{}, err
		}
	}

	var nextGeneration *cachedGeneration
	generation, err := withLockedDirectory(dst, createIfMissing, cfg, func(operation *lockedDirectory) (Generation, error) {
		current, err := readCurrentGeneration(ctx, operation.layout, operation.limits)
		hasCurrent := err == nil
		if err != nil && !errors.Is(err, ErrCurrentMissing) {
			return Generation{}, err
		}
		if hasCurrent {
			if err := index.ValidateMetadata(ctx, current.metadata.IndexMetadata); err != nil {
				return Generation{}, mapDomainError(err)
			}
		}
		if current.manifest.GenerationID != expectedCurrentGeneration.ID {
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
		nextGeneration = cfg.reuse.newGeneration(dst, snapshot.Revision.ID)
		cached := cfg.reuse.segmentsFor(nextGeneration, current.manifestRef)
		segmentRefs, err := operation.persistSegments(ctx, snapshot.Segments, current, cached)
		if err != nil {
			return Generation{}, err
		}
		manifestRef, err := operation.writeGeneration(ctx, nextID, state, segmentRefs)
		if err != nil {
			return Generation{}, err
		}
		if err := operation.publishCurrent(ctx, currentcodec.Current{
			GenerationID: nextID,
			ManifestHash: manifestRef.SHA256,
		}); err != nil {
			return Generation{}, err
		}
		nextGeneration.recordSegments(manifestRef, snapshot.Segments, segmentRefs)
		return Generation{ID: nextID}, nil
	})
	cfg.reuse.update(nextGeneration, err)
	return generation, err
}

func (d *lockedDirectory) persistSegments(ctx context.Context, segments []index.SegmentSnapshot, current storedGeneration, cached map[index.SegmentID]cachedSegment) ([]manifestcodec.SegmentRef, error) {
	// Segment order follows vector IDs, not necessarily segment IDs. This
	// lookup finds a candidate, but a matching ID alone does not establish reuse.
	currentRefs := make(map[index.SegmentID]int, len(current.metadata.Segments))
	for i, segment := range current.metadata.Segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, err
		}
		currentRefs[segment.ID] = i
	}
	segmentRefs := make([]manifestcodec.SegmentRef, len(segments))

	for i, segment := range segments {
		if position, ok := currentRefs[segment.ID]; ok {
			candidate := current.manifest.Segments[position]
			entry, found := cached[segment.ID]
			matches := found && entry.ref == candidate && entry.identity == segment.Index.Identity()
			if !matches {
				var err error
				matches, err = matchesSegment(ctx, d.limits, d.checkpoints, segment.Index, candidate)
				if err != nil {
					return nil, err
				}
			}
			if matches {
				if err := d.verifyReusedSegment(ctx, candidate); err != nil {
					return nil, err
				}
				segmentRefs[i] = candidate
				continue
			}
		}
		ref, err := d.writeSegment(ctx, segment.Index)
		if err != nil {
			return nil, err
		}
		segmentRefs[i] = ref
	}
	return segmentRefs, nil
}

// prepareState checks the metadata and corresponding segments and
// computes the SSTA record size without encoding the record or writing files.
func prepareState(
	ctx context.Context,
	snapshot index.Snapshot,
	pipeline *service.PipelineConfig,
	limits Limits,
) (statecodec.PreparedState, error) {
	metadata := snapshot.Metadata()
	if metadata.Config.Representation != vector.Float32 {
		return statecodec.PreparedState{}, fmt.Errorf("%w: Int8 generation persistence is not supported", ErrUnsupportedVersion)
	}
	record := statecodec.State{IndexMetadata: metadata, Pipeline: pipeline}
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

package index

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/currentcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type saveBaseReader func(context.Context, *lockedDirectory, Generation, indexRevision, *PipelineContract) (storedGeneration, error)

// readSaveBase accepts an empty directory for a first save; otherwise CURRENT
// must identify the expected generation of the same index and pipeline.
func readSaveBase(ctx context.Context, d *lockedDirectory, expected Generation, revision indexRevision, pipeline *PipelineContract) (storedGeneration, error) {
	current, err := readCurrentGeneration(ctx, d.layout, d.limits)
	if errors.Is(err, ErrCurrentMissing) {
		if expected.ID != 0 {
			return storedGeneration{}, fmt.Errorf("%w: expected generation %d, CURRENT is missing", ErrStaleGeneration, expected.ID)
		}
		return storedGeneration{}, nil
	}
	if err != nil {
		return storedGeneration{}, err
	}
	if err := validateMetadata(ctx, current.metadata.indexMetadata); err != nil {
		return storedGeneration{}, mapDomainError(err)
	}
	actual := current.locator()
	if actual.ID != expected.ID {
		return storedGeneration{}, fmt.Errorf("%w: expected generation %d, got %d", ErrStaleGeneration, expected.ID, actual.ID)
	}
	if actual.ManifestHash != expected.ManifestHash {
		return storedGeneration{}, fmt.Errorf("%w: manifest hash changed for generation %d", ErrStaleGeneration, actual.ID)
	}
	diskConfig := revision.Config
	diskConfig.Representation = vector.Float32
	if err := checkSameIndex(current.metadata, revision.ID, diskConfig, pipeline); err != nil {
		return storedGeneration{}, err
	}
	return current, nil
}

func (s *storeState) writeSnapshot(ctx context.Context, snapshot indexSnapshot, readBase saveBaseReader) (Generation, error) {
	s.mu.Lock()
	base := s.status.Generation
	s.mu.Unlock()
	return s.writeRows(ctx, snapshot, s.pipeline(), base, readBase, snapshot.AddedVectors())
}

func (s *storeState) writeRows(
	ctx context.Context,
	snapshot indexSnapshot,
	pipeline *PipelineContract,
	expectedCurrentGeneration Generation,
	readBase saveBaseReader,
	additions iter.Seq2[VectorID, vector.Vector],
) (Generation, error) {
	dst, cfg := s.root, s.cfg
	// Repopulate only after the operation lock has closed successfully.
	previous := s.cache
	s.cache = nil
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}

	// Validate the detached domain state before acquiring filesystem resources.
	state, err := prepareState(ctx, snapshot, pipeline, cfg.limits)
	if err != nil {
		return Generation{}, classifyStorageError(err)
	}
	if expectedCurrentGeneration.ID != 0 {
		if _, err := os.Lstat(dst); errors.Is(err, os.ErrNotExist) {
			return Generation{}, ErrStaleGeneration
		} else if err != nil {
			return Generation{}, err
		}
	}

	var next *segmentCache
	mode := createIfMissing
	if expectedCurrentGeneration.ID != 0 {
		mode = requireExisting
	}
	generation, err := withLockedDirectory(dst, mode, cfg, func(operation *lockedDirectory) (Generation, error) {
		current, err := readBase(ctx, operation, expectedCurrentGeneration, snapshot.Revision, pipeline)
		if err != nil {
			return Generation{}, err
		}
		// Additions are ordered, so checking the minimum also covers
		// candidates where compaction reuses existing segment objects.
		for id := range snapshot.AddedVectors() {
			if id <= current.metadata.MaxAllocatedVectorID {
				return Generation{}, ErrStaleGeneration
			}
			break
		}
		if err := operation.syncLayout(ctx); err != nil {
			return Generation{}, err
		}

		nextID, err := operation.nextGenerationID()
		if err != nil {
			return Generation{}, err
		}
		root, _ := os.Stat(dst)
		var cached map[SegmentID]cachedSegment
		if previous != nil && previous.manifest == current.manifestRef && os.SameFile(previous.root, root) {
			cached = previous.segments
		}
		segmentRefs, err := operation.persistSegments(ctx, snapshot, current, cached, additions)
		if err != nil {
			return Generation{}, err
		}
		manifestRef, err := operation.writeGeneration(ctx, nextID, current.locator(), state, segmentRefs)
		if err != nil {
			return Generation{}, err
		}
		if err := operation.publishCurrent(ctx, currentcodec.Current{
			GenerationID: nextID,
			ManifestHash: manifestRef.SHA256,
		}); err != nil {
			return Generation{}, err
		}
		next = newSegmentCache(root, manifestRef, snapshot.Segments, segmentRefs)
		return Generation{ID: nextID, ManifestHash: manifestRef.SHA256}, nil
	})
	if err == nil {
		s.cache = next
	}
	return generation, err
}

func (d *lockedDirectory) persistSegments(ctx context.Context, snapshot indexSnapshot, current storedGeneration, cached map[SegmentID]cachedSegment, additions iter.Seq2[VectorID, vector.Vector]) ([]manifestcodec.SegmentRef, error) {
	// Segment order follows vector IDs, not necessarily segment IDs. This
	// lookup finds a candidate, but a matching ID alone does not establish reuse.
	currentRefs := make(map[SegmentID]int, len(current.metadata.Segments))
	for i, segment := range current.metadata.Segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, err
		}
		currentRefs[segment.ID] = i
	}
	segmentRefs := make([]manifestcodec.SegmentRef, len(snapshot.Segments))

	for i, segment := range snapshot.Segments {
		if position, ok := currentRefs[segment.ID]; ok {
			candidate := current.manifest.Segments[position]
			entry, found := cached[segment.ID]
			matches := found && entry.ref == candidate
			if matches && entry.identity != segment.Index.Identity() {
				return nil, ErrStaleGeneration
			}
			if !slices.Equal(segment.Rows, current.metadata.Segments[position].Rows) {
				return nil, ErrStaleGeneration
			}
			if !matches {
				if err := verifyGraphIdentity(ctx, d.checkpoints, segment.Index, candidate); err != nil {
					return nil, err
				}
			}
			if err := d.verifyReusedSegment(ctx, candidate); err != nil {
				return nil, err
			}
			segmentRefs[i] = candidate
			continue
		}
		vectors := d.getVectorsToSave(ctx, current, segment.Rows, additions)
		ref, err := d.writeSegment(ctx, segment.Index, vectors)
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
	snapshot indexSnapshot,
	pipeline *PipelineContract,
	limits Limits,
) (statecodec.Prepared[*storedState], error) {
	metadata := snapshot.Metadata()
	// SVEC is always canonical Float32, regardless of the live search matrix.
	metadata.Config.Representation = vector.Float32
	record := storedState{indexMetadata: metadata, Pipeline: pipeline}
	// Check the domain even for a candidate supplied directly to the private
	// write helper. The SSTA codec enforces separate external budgets.
	if err := validateMetadata(ctx, metadata); err != nil {
		return statecodec.Prepared[*storedState]{}, err
	}
	if pipeline != nil {
		if err := pipeline.ValidateCanonical(metadata.Config); err != nil {
			return statecodec.Prepared[*storedState]{}, err
		}
	}
	for i, segment := range snapshot.Segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return statecodec.Prepared[*storedState]{}, err
		}
		if err := validateSegmentCompatibility(segment.Index, snapshot.Revision.Config, len(segment.Rows)); err != nil {
			return statecodec.Prepared[*storedState]{}, fmt.Errorf("segment %d: %w", segment.ID, err)
		}
		if err := validateSegmentLimits(segment.Index, limits); err != nil {
			return statecodec.Prepared[*storedState]{}, err
		}
	}
	return statecodec.Prepare(&record, limits.stateConfig())
}

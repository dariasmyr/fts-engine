package persistence

import (
	"context"
	"errors"
	"iter"
	"os"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/currentcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type saveBaseReader func(context.Context, *lockedDirectory, Generation, index.Revision, *encoding.PipelineContract) (storedGeneration, error)

// readSaveBase accepts an empty directory for a first save; otherwise CURRENT
// must identify the expected generation of the same index and pipeline.
func readSaveBase(ctx context.Context, d *lockedDirectory, expected Generation, revision index.Revision, pipeline *encoding.PipelineContract) (storedGeneration, error) {
	current, err := readCurrentGeneration(ctx, d.layout, d.limits)
	if errors.Is(err, ErrCurrentMissing) {
		if expected.ID != 0 {
			return storedGeneration{}, ErrStaleGeneration
		}
		return storedGeneration{}, nil
	}
	if err != nil {
		return storedGeneration{}, err
	}
	if err := index.ValidateMetadata(ctx, current.metadata.IndexMetadata); err != nil {
		return storedGeneration{}, mapDomainError(err)
	}
	if current.locator() != expected {
		return storedGeneration{}, ErrStaleGeneration
	}
	diskConfig := revision.Config
	diskConfig.Representation = vector.Float32
	if err := checkSameIndex(current.metadata, revision.ID, diskConfig, pipeline); err != nil {
		return storedGeneration{}, err
	}
	return current, nil
}

func (s *Store) writeSnapshot(ctx context.Context, snapshot index.Snapshot, readBase saveBaseReader) (Generation, error) {
	return s.writeRows(ctx, snapshot, s.pipeline(), s.Status().Generation, readBase, snapshot.AddedVectors())
}

func (s *Store) writeRows(
	ctx context.Context,
	snapshot index.Snapshot,
	pipeline *encoding.PipelineContract,
	expectedCurrentGeneration Generation,
	readBase saveBaseReader,
	additions iter.Seq2[index.VectorID, vector.Vector],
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
		return Generation{}, err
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
		var cached map[index.SegmentID]cachedSegment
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

func (d *lockedDirectory) persistSegments(ctx context.Context, snapshot index.Snapshot, current storedGeneration, cached map[index.SegmentID]cachedSegment, additions iter.Seq2[index.VectorID, vector.Vector]) ([]manifestcodec.SegmentRef, error) {
	// Segment order follows vector IDs, not necessarily segment IDs. This
	// lookup finds a candidate, but a matching ID alone does not establish reuse.
	currentRefs := make(map[index.SegmentID]int, len(current.metadata.Segments))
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
	snapshot index.Snapshot,
	pipeline *encoding.PipelineContract,
	limits Limits,
) (statecodec.PreparedState, error) {
	metadata := snapshot.Metadata()
	// SVEC is always canonical Float32, regardless of the live search matrix.
	metadata.Config.Representation = vector.Float32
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
		if err := index.ValidateSegmentCompatibility(segment.Index, snapshot.Revision.Config, len(segment.Rows)); err != nil {
			return statecodec.PreparedState{}, mapDomainError(err)
		}
		if err := validateSegmentLimits(segment.Index, limits); err != nil {
			return statecodec.PreparedState{}, err
		}
	}
	state, err := statecodec.PrepareState(record, limits.stateConfig())
	return state, mapFormatError(err)
}

package index

import (
	"context"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/internal/ordinalset"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// validateMetadata validates committed domain state without physical indexes.
// It reads but does not retain or modify the supplied metadata.
func validateMetadata(ctx context.Context, metadata indexMetadata) error {
	_, err := scanSegments(ctx, metadata.indexRevision, len(metadata.Segments), func(i int) segmentMetadata {
		return metadata.Segments[i]
	}, nil)
	return err
}

// validateMetadataHeader checks committed metadata fields that do not require
// inspecting rows. It does not establish that the metadata can be restored.
func validateMetadataHeader(metadata indexMetadata) error {
	return validateHeader(metadata.indexRevision, len(metadata.Segments))
}

func validateHeader(header indexRevision, segments int) error {
	if err := header.Config.ValidateCanonical(); err != nil {
		return err
	}
	if header.ID == (IndexID{}) {
		return fmt.Errorf("%w: empty index ID", ErrInternalState)
	}
	if header.NextSegmentID == 0 {
		return fmt.Errorf("%w: zero NextSegmentID", ErrInternalState)
	}
	if limit := header.Config.Operational.Capacity.MaxSegments; segments > limit {
		return fmt.Errorf("%w: %d segments exceed MaxSegments=%d", ErrCapacityExceeded, segments, limit)
	}
	return nil
}

// segmentAt is called once per segment, outside the row scan. restore can
// validate its paired segments directly without materializing another table.
func scanSegments(ctx context.Context, metadata indexRevision, count int, segmentAt func(int) segmentMetadata, locations *locationTable) (map[document.ID]documentVectors, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateHeader(metadata, count); err != nil {
		return nil, err
	}
	capacity := metadata.Config.Operational.Capacity

	type chunkKey struct {
		docID document.ID
		chunk ChunkID
	}
	segmentIDs := make(map[SegmentID]struct{}, count)
	documents := make(map[document.ID]documentVectors)
	var previousVectorID VectorID
	var maxSegmentID SegmentID
	var live, stale int
	for i := range count {
		segment := segmentAt(i)
		if i%16 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if segment.ID == 0 || uint64(len(segment.Rows)) > math.MaxUint32 {
			return nil, fmt.Errorf("%w: position %d has ID %d and %d rows", ErrInvalidSegment, i, segment.ID, len(segment.Rows))
		}
		if _, exists := segmentIDs[segment.ID]; exists {
			return nil, fmt.Errorf("%w: duplicate segment ID %d", ErrInvalidSegment, segment.ID)
		}
		segmentIDs[segment.ID] = struct{}{}
		maxSegmentID = max(maxSegmentID, segment.ID)
		if err := ordinalset.ValidateWords(uint32(len(segment.Rows)), segment.LivenessWords); err != nil {
			return nil, fmt.Errorf("%w: segment %d: %w", ErrInvalidSegment, segment.ID, err)
		}

		seenChunks := make(map[chunkKey]struct{}, len(segment.Rows))
		for j, row := range segment.Rows {
			if err := contextcheck.PeriodicError(ctx, j); err != nil {
				return nil, err
			}
			if row.VectorID <= previousVectorID {
				return nil, fmt.Errorf("%w: segment %d row %d has VectorID %d after %d", ErrInvalidSegment, segment.ID, j, row.VectorID, previousVectorID)
			}
			previousVectorID = row.VectorID
			if err := row.Chunk.ValidateMetadata(); err != nil {
				return nil, fmt.Errorf("%w: segment %d row %d: %w", ErrInvalidSegment, segment.ID, j, err)
			}
			key := chunkKey{docID: row.Chunk.DocID, chunk: row.Chunk.ID}
			if _, exists := seenChunks[key]; exists {
				return nil, fmt.Errorf("%w: segment %d row %d repeats a document chunk", ErrInvalidSegment, segment.ID, j)
			}
			seenChunks[key] = struct{}{}

			ordinal := vector.Ordinal(j)
			if !ordinalset.AllowsWord(segment.LivenessWords, ordinal) {
				if stale == capacity.MaxStaleVectors {
					return nil, fmt.Errorf("%w: segment %d row %d exceeds MaxStaleVectors=%d", ErrCapacityExceeded, segment.ID, j, capacity.MaxStaleVectors)
				}
				stale++
				continue
			}
			if live == capacity.MaxLiveVectors {
				return nil, fmt.Errorf("%w: segment %d row %d exceeds MaxLiveVectors=%d", ErrCapacityExceeded, segment.ID, j, capacity.MaxLiveVectors)
			}
			live++
			version := documents[key.docID]
			if version.count == 0 {
				version.first = row.VectorID
			} else if version.first < segment.Rows[0].VectorID || row.VectorID-version.first != VectorID(version.count) {
				// Globally increasing IDs make the first row a segment boundary.
				// Subtraction cannot wrap: first was already scanned.
				return nil, fmt.Errorf("%w: non-contiguous document vectors at segment %d row %d", ErrInvalidSegment, segment.ID, j)
			}
			if version.count == metadata.Config.Operational.Ingestion.MaxChunksPerDocument {
				return nil, fmt.Errorf("%w: segment %d row %d exceeds MaxChunksPerDocument=%d", ErrInvalidSegment, segment.ID, j, version.count)
			}
			version.count++
			documents[key.docID] = version
			if locations != nil {
				if err := locations.set(row.VectorID, vectorLocation{segment: segment.ID, ordinal: ordinal}); err != nil {
					return nil, err
				}
			}
		}
	}
	if metadata.MaxAllocatedVectorID < previousVectorID {
		return nil, fmt.Errorf("%w: VectorID %d exceeds MaxAllocatedVectorID=%d", ErrInternalState, previousVectorID, metadata.MaxAllocatedVectorID)
	}
	if metadata.NextSegmentID <= maxSegmentID {
		return nil, fmt.Errorf("%w: NextSegmentID=%d must exceed %d", ErrInternalState, metadata.NextSegmentID, maxSegmentID)
	}
	return documents, ctx.Err()
}

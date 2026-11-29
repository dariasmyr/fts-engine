package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

// validatePersistedStateMetadata checks domain invariants that do not require
// opening vector or graph objects. Wire syntax and allocation bounds remain the
// responsibility of generationformat; object-dependent checks remain in Restore.
func validatePersistedStateMetadata(ctx context.Context, state generationformat.IndexState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	capacity := state.Config.Operational.Capacity
	if len(state.Segments) > capacity.MaxSegments {
		return ErrLimitExceeded
	}

	type chunkKey struct {
		documentID fts.DocID
		chunkID    semantic.ChunkID
	}
	type documentVersion struct {
		segmentID semantic.SegmentID
		first     semantic.VectorID
		count     int
	}

	segmentIDs := make(map[semantic.SegmentID]struct{}, len(state.Segments))
	documents := make(map[fts.DocID]documentVersion)
	var previousVectorID semantic.VectorID
	var maxSegmentID semantic.SegmentID
	var liveCount, staleCount int
	havePreviousVector := false

	for segmentIndex, segment := range state.Segments {
		if segmentIndex%16 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if segment.ID == 0 {
			return ErrCorrupt
		}
		if _, exists := segmentIDs[segment.ID]; exists {
			return ErrCorrupt
		}
		segmentIDs[segment.ID] = struct{}{}
		maxSegmentID = max(maxSegmentID, segment.ID)

		seenChunks := make(map[chunkKey]struct{}, len(segment.Rows))
		for rowIndex, row := range segment.Rows {
			if err := contextcheck.PeriodicError(ctx, rowIndex); err != nil {
				return err
			}
			if row.VectorID == 0 || (havePreviousVector && row.VectorID <= previousVectorID) {
				return ErrCorrupt
			}
			havePreviousVector = true
			previousVectorID = row.VectorID
			if err := row.Chunk.ValidateMetadata(); err != nil {
				return ErrCorrupt
			}
			key := chunkKey{documentID: row.Chunk.DocID, chunkID: row.Chunk.ID}
			if _, exists := seenChunks[key]; exists {
				return ErrCorrupt
			}
			seenChunks[key] = struct{}{}

			if !metadataRowLive(segment.LivenessWords, rowIndex) {
				staleCount++
				continue
			}
			liveCount++
			version := documents[row.Chunk.DocID]
			if version.count == 0 {
				version.segmentID = segment.ID
				version.first = row.VectorID
			} else {
				expected := version.first + semantic.VectorID(version.count)
				if expected < version.first || version.segmentID != segment.ID || row.VectorID != expected {
					return ErrCorrupt
				}
			}
			version.count++
			if version.count > state.Config.Operational.Ingestion.MaxChunksPerDocument {
				return ErrLimitExceeded
			}
			documents[row.Chunk.DocID] = version
		}
	}

	if state.MaxAllocatedVectorID < previousVectorID || state.NextSegmentID <= maxSegmentID {
		return ErrCorrupt
	}
	if liveCount > capacity.MaxLiveVectors || staleCount > capacity.MaxStaleVectors {
		return ErrLimitExceeded
	}
	return nil
}

func metadataRowLive(words []uint64, row int) bool {
	return words[row/64]&(uint64(1)<<uint(row%64)) != 0
}

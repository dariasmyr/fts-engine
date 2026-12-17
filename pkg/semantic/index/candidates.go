package index

import (
	"context"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// collectCandidates is the ANN retrieval layer. It knows nothing about
// document grouping. It returns at most request.candidateChunks hits, unique
// by (DocID, ChunkID) and sorted by compareChunkHits.
func collectCandidates(
	ctx context.Context,
	segments []segmentView,
	liveCount int,
	queryVectors []vector.Vector,
	request searchRequest,
) ([]ChunkHit, DocumentSearchResult, error) {
	type chunkKey struct {
		documentID document.ID
		chunkID    ChunkID
	}
	result := DocumentSearchResult{Stats: hnsw.SearchStats{Termination: hnsw.TerminationComplete}}
	active := make([]segmentView, 0, len(segments))
	segmentCapacities := make([]int, 0, len(segments))
	for i, view := range segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, DocumentSearchResult{}, err
		}
		if view.liveness.AllowedOrdinalCount() > 0 {
			active = append(active, view)
			segmentCapacities = append(segmentCapacities, view.segment.len())
		}
	}
	plan, err := planVisitBudget(ctx, len(queryVectors), segmentCapacities, request.visitLimit)
	if err != nil {
		return nil, DocumentSearchResult{}, err
	}

	mergeCapacity := candidateMergeCapacity(
		liveCount,
		request.candidateChunks,
		len(queryVectors),
		len(active),
	)
	merged := make(map[chunkKey]ChunkHit, mergeCapacity)
	visitLimited := false
	mergedHits := 0
	for queryIndex, queryVector := range queryVectors {
		for segmentIndex, view := range active {
			if err := ctx.Err(); err != nil {
				return nil, DocumentSearchResult{}, err
			}
			visitLimit := plan.limitFor(queryIndex, segmentIndex, len(queryVectors), segmentCapacities)
			if visitLimit == 0 {
				visitLimited = true
				continue
			}
			partial, err := view.search(
				ctx,
				queryVector,
				min(request.candidateChunks, view.liveness.AllowedOrdinalCount()),
				hnsw.QueryConfig{EfSearch: request.efSearch, VisitLimit: visitLimit},
			)
			if err != nil {
				return nil, DocumentSearchResult{}, err
			}
			result.HNSWSearches++
			mergeSearchStats(&result.Stats, partial.Stats)
			visitLimited = visitLimited || partial.Incomplete
			for _, hit := range partial.Hits {
				if err := contextcheck.PeriodicError(ctx, mergedHits); err != nil {
					return nil, DocumentSearchResult{}, err
				}
				mergedHits++
				key := chunkKey{documentID: hit.Ref.DocID, chunkID: hit.Ref.ID}
				previous, exists := merged[key]
				if !exists || compareChunkHits(hit, previous) < 0 {
					merged[key] = hit
				}
			}
		}
	}

	candidates := make([]ChunkHit, 0, len(merged))
	i := 0
	for _, hit := range merged {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, DocumentSearchResult{}, err
		}
		candidates = append(candidates, hit)
		i++
	}
	if err := ctx.Err(); err != nil {
		return nil, DocumentSearchResult{}, err
	}
	slices.SortFunc(candidates, compareChunkHits)
	if err := ctx.Err(); err != nil {
		return nil, DocumentSearchResult{}, err
	}
	candidateLimited := request.candidateChunks < liveCount
	if len(candidates) > request.candidateChunks {
		candidates = candidates[:request.candidateChunks]
		candidateLimited = true
	}
	result.CandidateChunks = len(candidates)
	result.GroupingIncomplete = visitLimited || candidateLimited
	switch {
	case visitLimited:
		result.Stats.Termination = hnsw.TerminationVisitLimit
	case candidateLimited:
		result.Stats.Termination = "candidate_limit"
	default:
		result.Stats.Termination = hnsw.TerminationComplete
	}
	return candidates, result, nil
}

func candidateMergeCapacity(liveCount, candidatesPerSearch, queryCount, segmentCount int) int {
	if liveCount <= 0 || candidatesPerSearch <= 0 || queryCount <= 0 || segmentCount <= 0 {
		return 0
	}
	capacity := min(liveCount, candidatesPerSearch)
	if capacity >= liveCount || queryCount > liveCount/capacity {
		return liveCount
	}
	capacity *= queryCount
	if capacity >= liveCount || segmentCount > liveCount/capacity {
		return liveCount
	}
	return capacity * segmentCount
}

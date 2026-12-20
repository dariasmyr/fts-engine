package index

import (
	"context"
	"fmt"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// collectCandidates keeps the best distance per chunk across query vectors
// and attempts. A wider search need not return the same neighbors.
func collectCandidates(
	ctx context.Context,
	segments []segmentView,
	liveCount int,
	queryVectors []vector.Vector,
	request searchRequest,
) ([]chunkHit, DocumentSearchResult, error) {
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
	candidateCount := min(max(request.k, request.efSearch), request.maxCandidates)
	maxCandidateCount := min(request.maxCandidates, request.maxEfSearch, liveCount)
	maxUniqueCandidates := min(liveCount, request.visitLimit)
	mergeCapacity := candidateMergeCapacity(
		maxUniqueCandidates,
		candidateCount,
		len(queryVectors),
		len(active),
	)
	merged := make(map[chunkKey]chunkHit, mergeCapacity)
	docs := make(map[document.ID]struct{})
	visitLimited := false
	mergedHits := 0
	for {
		remaining := request.visitLimit - result.Stats.VisitedNodes
		plan, err := planVisitBudget(ctx, len(queryVectors), segmentCapacities, remaining)
		if err != nil {
			return nil, DocumentSearchResult{}, err
		}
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
					candidateCount,
					hnsw.QueryConfig{EfSearch: request.efSearch, VisitLimit: visitLimit},
				)
				if err != nil {
					return nil, DocumentSearchResult{}, fmt.Errorf("query vector %d, segment %d: %w", queryIndex, view.segment.id, err)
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
					if !exists && candidateCount < maxCandidateCount && len(docs) < request.k {
						docs[key.documentID] = struct{}{}
					}
					if !exists || compareChunkHits(hit, previous) < 0 {
						merged[key] = hit
					}
				}
			}
		}

		// Widen only while more chunks can help fill the document request.
		if visitLimited || candidateCount >= maxCandidateCount || len(docs) == request.k ||
			len(merged) >= min(liveCount, request.maxCandidates) {
			break
		}
		if result.Stats.VisitedNodes >= request.visitLimit {
			visitLimited = true
			break
		}
		candidateCount += min(candidateCount, maxCandidateCount-candidateCount)
	}

	candidates := make([]chunkHit, 0, len(merged))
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
	candidates = candidates[:min(len(candidates), request.maxCandidates)]
	candidateLimited := len(candidates) < liveCount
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

func candidateMergeCapacity(maxUniqueCandidates, candidatesPerSearch, queryCount, segmentCount int) int {
	if maxUniqueCandidates <= 0 || candidatesPerSearch <= 0 || queryCount <= 0 || segmentCount <= 0 {
		return 0
	}
	capacity := min(maxUniqueCandidates, candidatesPerSearch)
	if capacity >= maxUniqueCandidates || queryCount > maxUniqueCandidates/capacity {
		return maxUniqueCandidates
	}
	capacity *= queryCount
	if capacity >= maxUniqueCandidates || segmentCount > maxUniqueCandidates/capacity {
		return maxUniqueCandidates
	}
	return capacity * segmentCount
}

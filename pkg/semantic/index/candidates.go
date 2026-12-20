package index

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// collectCandidates keeps the best chunk per document across all segment searches.
func collectCandidates(
	ctx context.Context,
	segments []segmentView,
	liveCount int,
	queryVectors []vector.Vector,
	request QueryConfig,
) (bestChunks, DocumentSearchResult, error) {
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
	plan, err := planVisitBudget(ctx, len(queryVectors), segmentCapacities, request.VisitLimit)
	if err != nil {
		return nil, DocumentSearchResult{}, err
	}
	maxUniqueCandidates := min(liveCount, request.VisitLimit)
	mergeCapacity := candidateMergeCapacity(
		maxUniqueCandidates,
		request.EfSearch,
		len(queryVectors),
		len(active),
	)
	best := make(bestChunks, mergeCapacity)
	// Live chunks belong to a single segment. Only multiple query vectors
	// can return the same chunk more than once.
	type chunkKey struct {
		documentID document.ID
		chunkID    ChunkID
	}
	var seen map[chunkKey]struct{}
	if len(queryVectors) > 1 {
		seen = make(map[chunkKey]struct{}, mergeCapacity)
	}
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
				hnsw.QueryConfig{EfSearch: request.EfSearch, VisitLimit: visitLimit},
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
				if seen != nil {
					seen[chunkKey{hit.Ref.DocID, hit.Ref.ID}] = struct{}{}
				}
				best.add(hit)
			}
		}
	}

	result.CandidateChunks = mergedHits
	if seen != nil {
		result.CandidateChunks = len(seen)
	}
	result.DistinctDocuments = len(best)
	candidateLimited := result.CandidateChunks < liveCount
	result.GroupingIncomplete = visitLimited || candidateLimited
	switch {
	case visitLimited:
		result.Stats.Termination = hnsw.TerminationVisitLimit
	case candidateLimited:
		result.Stats.Termination = "candidate_limit"
	default:
		result.Stats.Termination = hnsw.TerminationComplete
	}
	return best, result, nil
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

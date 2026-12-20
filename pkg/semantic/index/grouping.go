package index

import (
	"context"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// groupDocumentHits consumes the globally budgeted, unique (DocID, ChunkID)
// hits from collectCandidates in compareChunkHits order. The first chunk for
// each document is its best, with ties broken by chunk ID.
func groupDocumentHits(ctx context.Context, candidates []chunkHit, k int) ([]DocumentHit, int, error) {
	if ctx == nil {
		return nil, 0, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	seen := make(map[document.ID]struct{})
	hits := make([]DocumentHit, 0, min(k, len(candidates)))
	for n, hit := range candidates {
		if err := contextcheck.PeriodicError(ctx, n); err != nil {
			return nil, 0, err
		}
		if _, ok := seen[hit.Ref.DocID]; ok {
			continue
		}
		seen[hit.Ref.DocID] = struct{}{}
		hits = append(hits, DocumentHit{BestChunk: hit.Ref, BestChunkDistance: hit.Distance})
	}

	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	slices.SortFunc(hits, compareDocumentHits)
	if len(hits) > k {
		hits = hits[:k]
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	return hits, len(seen), nil
}

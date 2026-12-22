package index

import (
	"context"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

type bestChunks map[document.ID]chunkHit

func (best bestChunks) add(hit chunkHit) {
	previous, found := best[hit.Ref.DocID]
	if !found || compareChunkHits(hit, previous) < 0 {
		best[hit.Ref.DocID] = hit
	}
}

func (best bestChunks) topDocuments(ctx context.Context, maxResults int) ([]DocumentHit, error) {
	hits := make([]DocumentHit, 0, len(best))
	for _, hit := range best {
		if err := contextcheck.PeriodicError(ctx, len(hits)); err != nil {
			return nil, err
		}
		hits = append(hits, DocumentHit{BestChunk: hit.Ref, BestChunkDistance: hit.Distance})
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(hits, compareDocumentHits)
	if len(hits) > maxResults {
		hits = hits[:maxResults]
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return hits, nil
}

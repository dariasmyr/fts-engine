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
// each document is its best; the remaining chunks already arrive in rank order.
func groupDocumentHits(ctx context.Context, candidates []ChunkHit, k, maxChunksPerDocument int) ([]DocumentHit, int, error) {
	if ctx == nil {
		return nil, 0, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	positions := make(map[document.ID]int)
	hits := make([]DocumentHit, 0, min(k, len(candidates)))
	for n, hit := range candidates {
		if err := contextcheck.PeriodicError(ctx, n); err != nil {
			return nil, 0, err
		}
		pos, ok := positions[hit.Ref.DocID]
		if !ok {
			pos = len(hits)
			positions[hit.Ref.DocID] = pos
			hits = append(hits, DocumentHit{DocID: hit.Ref.DocID, Distance: hit.Distance})
		}
		doc := &hits[pos]
		if len(doc.Chunks) < maxChunksPerDocument {
			doc.Chunks = append(doc.Chunks, hit)
		}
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
	return hits, len(positions), nil
}

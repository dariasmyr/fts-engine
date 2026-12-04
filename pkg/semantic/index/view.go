package index

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// IndexView is one immutable committed semantic index view. It owns neither
// mutable ingest state nor persistence resources, so old views remain usable
// while the index installs newer views.
type IndexView struct {
	segments     []segmentView
	version      IndexVersion
	liveCount    int
	searchLimits SearchLimits
	searchConfig hnsw.SearchConfig
	spec         vector.Spec
}

// DocumentIDs returns each live document in this committed view exactly once.
// The order is unspecified. The returned slice is owned by the caller.
func (v *IndexView) DocumentIDs(ctx context.Context) ([]document.ID, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	documentIDs := make([]document.ID, 0, v.liveCount)
	for segmentIndex, item := range v.segments {
		if err := contextcheck.PeriodicError(ctx, segmentIndex); err != nil {
			return nil, err
		}
		// A live document version occupies one contiguous VectorID range in one
		// segment, so adjacent live rows are sufficient to suppress its chunks.
		var previous document.ID
		for ordinal, row := range item.segment.rows {
			if err := contextcheck.PeriodicError(ctx, ordinal); err != nil {
				return nil, err
			}
			if !item.liveness.Allows(vector.Ordinal(ordinal)) || row.Chunk.DocID == previous {
				continue
			}
			previous = row.Chunk.DocID
			documentIDs = append(documentIDs, previous)
		}
	}
	return documentIDs, nil
}

func newIndexView(
	ctx context.Context,
	version IndexVersion,
	segments []segmentView,
	spec vector.Spec,
	searchLimits SearchLimits,
	search hnsw.SearchConfig,
) (*IndexView, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if spec.Dimensions() <= 0 {
		return nil, ErrInvalidConfig
	}
	view := &IndexView{
		segments:     segments,
		version:      version,
		searchLimits: searchLimits,
		searchConfig: search,
		spec:         spec,
	}
	for i, segment := range view.segments {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return nil, err
		}
		if segment.segment == nil || segment.liveness.TotalOrdinalCount() != uint32(segment.segment.len()) {
			return nil, ErrInternalState
		}
		view.liveCount += segment.liveness.AllowedOrdinalCount()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return view, nil
}

// Search validates and prepares raw query embeddings, then searches the
// immutable view.
func (s *IndexView) Search(
	ctx context.Context,
	queries [][]float32,
	k int,
	config QueryConfig,
) (DocumentSearchResult, error) {
	if s == nil {
		return DocumentSearchResult{}, ErrInvalidSegment
	}
	request, err := resolveSearchRequest(ctx, k, config, s.searchLimits, s.searchConfig)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	if len(queries) == 0 || len(queries) > s.searchLimits.MaxQueryChunks {
		return DocumentSearchResult{}, ErrInvalidQuery
	}

	values := make([]vector.Value, len(queries))
	for i, query := range queries {
		if err := ctx.Err(); err != nil {
			return DocumentSearchResult{}, err
		}
		value, err := s.spec.Prepare(query)
		if err != nil {
			return DocumentSearchResult{}, err
		}
		values[i] = value
	}

	if s.liveCount == 0 {
		return DocumentSearchResult{
			Hits:  []DocumentHit{},
			Stats: hnsw.SearchStats{Termination: hnsw.TerminationComplete},
		}, nil
	}
	candidates, result, err := collectCandidates(ctx, s.segments, s.liveCount, values, request)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	result.Hits, result.DistinctDocuments, err = groupDocumentHits(
		ctx,
		candidates,
		request.k,
		s.searchLimits.MaxChunksPerResult,
	)
	if err != nil {
		return DocumentSearchResult{}, err
	}
	return result, nil
}

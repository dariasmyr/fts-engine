package service

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// BatchOptions bounds parallel document processing. Zero values select
// one worker and one document per call.
type BatchOptions struct {
	Workers int
	// EmbedBatch limits texts per request. Zero preserves single-document
	// encoding, including its handling of multi-chunk documents.
	EmbedBatch int
	// DocumentBatch limits documents prepared together by one worker.
	// Zero uses EmbedBatch (at least one).
	DocumentBatch int
	// OnProgress receives the cumulative number of documents in successful
	// groups. Calls are serialized. Groups can finish out of input order.
	OnProgress func(completed int)
}

// AddDocumentsParallel stages documents without committing them. Custom
// encoders must support concurrent calls when Workers > 1. On failure it
// cancels outstanding work and waits for all workers. Some documents may
// already be staged; the progress count is not a resumable input offset.
func (s *Service) AddDocumentsParallel(ctx context.Context, docs []document.Document, opts BatchOptions) error {
	return opts.run(ctx, docs, func(ctx context.Context, _ int, group []document.Document) error {
		if opts.EmbedBatch == 0 {
			for _, doc := range group {
				if err := s.AddDocument(ctx, doc); err != nil {
					return fmt.Errorf("document %q: %w", doc.ID, err)
				}
			}
			return nil
		}
		return s.AddDocuments(ctx, group, opts.EmbedBatch)
	})
}

// EncodeDocumentsParallel runs a pipeline without an index and returns
// embeddings in input order. Unlike AddDocumentsParallel it retains all
// results in memory until the call completes.
func EncodeDocumentsParallel(ctx context.Context, p *encoding.Pipeline, docs []document.Document, opts BatchOptions) ([][]index.ChunkEmbedding, error) {
	if p == nil {
		return nil, fmt.Errorf("%w: nil pipeline", ErrInvalidConfig)
	}
	rows := make([][]index.ChunkEmbedding, len(docs))
	err := opts.run(ctx, docs, func(ctx context.Context, offset int, group []document.Document) error {
		if opts.EmbedBatch == 0 {
			for i, doc := range group {
				row, err := p.EncodeDocument(ctx, doc)
				if err != nil {
					return fmt.Errorf("document %q: %w", doc.ID, err)
				}
				rows[offset+i] = row
			}
			return nil
		}
		batch, err := p.EncodeDocuments(ctx, group, opts.EmbedBatch)
		if err != nil {
			return err
		}
		copy(rows[offset:], batch)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func (o BatchOptions) run(ctx context.Context, docs []document.Document, visit func(context.Context, int, []document.Document) error) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if o.Workers < 0 || o.DocumentBatch < 0 || o.EmbedBatch < 0 {
		return fmt.Errorf("%w: workers and batch sizes cannot be negative", ErrInvalidConfig)
	}
	if len(docs) == 0 || ctx.Err() != nil {
		return context.Cause(ctx)
	}
	size := o.DocumentBatch
	if size == 0 {
		size = max(1, o.EmbedBatch)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	var next atomic.Uint64
	var progressMu sync.Mutex
	completed := 0
	groups := 1 + (len(docs)-1)/size
	for range min(max(1, o.Workers), groups) {
		wg.Go(func() {
			for ctx.Err() == nil {
				n := next.Add(1) - 1
				if n >= uint64(groups) {
					return
				}
				start := int(n) * size
				end := start + min(size, len(docs)-start)
				group := docs[start:end:end]

				if err := visit(ctx, start, group); err != nil {
					cancel(err)
					return
				}
				if o.OnProgress != nil {
					progressMu.Lock()
					completed += len(group)
					o.OnProgress(completed)
					progressMu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	return context.Cause(ctx)
}

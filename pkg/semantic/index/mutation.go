package index

import (
	"context"
	"fmt"
	"math"
	"sort"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type pendingBatch struct {
	additions []pendingVector
	removals  []VectorID
}

func (p pendingBatch) empty() bool {
	return len(p.additions) == 0 && len(p.removals) == 0
}

func (p *pendingBatch) reset() {
	p.additions = nil
	p.removals = nil
}

type pendingVector struct {
	row    vectorRow
	vector vector.Vector
}

type vectorLocation struct {
	segment SegmentID
	ordinal vector.Ordinal
}

// documentVectors is the contiguous VectorID range owned by the current
// document version. IDs remain stable across compaction; ordinals do not.
type documentVectors struct {
	first VectorID
	count int
}

func (v documentVectors) vectorID(index int) VectorID {
	return v.first + VectorID(index)
}

// AddDocument validates, copies, prepares, and stages one document's raw chunk
// embeddings in memory. It never retains caller-owned embedding buffers and is
// invisible to search until Commit. It performs no persistence I/O.
func (i Index) AddDocument(ctx context.Context, docID document.ID, batch []ChunkEmbedding) error {
	chunks, err := i.prepareBatch(ctx, docID, batch)
	if err != nil {
		return err
	}
	return i.applyMutation(ctx, func() error {
		return i.addDocument(docID, chunks)
	})
}

// ReplaceDocument stages an in-memory replacement for the current document
// version. It performs no persistence I/O.
func (i Index) ReplaceDocument(ctx context.Context, docID document.ID, batch []ChunkEmbedding) error {
	chunks, err := i.prepareBatch(ctx, docID, batch)
	if err != nil {
		return err
	}
	return i.applyMutation(ctx, func() error {
		return i.replaceDocument(docID, chunks)
	})
}

// DeleteDocument stages an in-memory deletion. The committed view is unchanged
// until Commit. It performs no persistence I/O.
func (i Index) DeleteDocument(ctx context.Context, docID document.ID) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateDocID(docID); err != nil {
		return err
	}
	return i.applyMutation(ctx, func() error {
		return i.deleteDocument(docID)
	})
}

type chunkValue struct {
	ref    Ref
	vector vector.Vector
}

func (i Index) prepareBatch(ctx context.Context, docID document.ID, batch []ChunkEmbedding) ([]chunkValue, error) {
	if i.state == nil {
		return nil, fmt.Errorf("%w: uninitialized index", ErrInvalidConfig)
	}
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	maxChunks := i.state.config.Operational.Ingestion.MaxChunksPerDocument
	if len(batch) == 0 || len(batch) > maxChunks {
		return nil, fmt.Errorf("%w: chunks=%d, MaxChunksPerDocument=%d", ErrInvalidBatch, len(batch), maxChunks)
	}
	if err := validateDocID(docID); err != nil {
		return nil, err
	}
	seenChunks := make(map[ChunkID]struct{}, len(batch))
	chunks := make([]chunkValue, len(batch))
	for n, item := range batch {
		if err := contextcheck.PeriodicError(ctx, n); err != nil {
			return nil, err
		}
		if err := item.Ref.ValidateMetadata(); err != nil {
			return nil, fmt.Errorf("%w: chunk %d: %w", ErrInvalidBatch, n, err)
		}
		if item.Ref.DocID != docID {
			return nil, fmt.Errorf("%w: chunk %d DocID=%q, expected %q", ErrInvalidBatch, n, item.Ref.DocID, docID)
		}
		if _, exists := seenChunks[item.Ref.ID]; exists {
			return nil, fmt.Errorf("%w: chunk %d repeats ID %q", ErrInvalidBatch, n, item.Ref.ID)
		}
		seenChunks[item.Ref.ID] = struct{}{}
		value, err := i.state.spec.Prepare(item.Embedding)
		if err != nil {
			cause := fmt.Errorf("chunk %d embedding: %w", n, err)
			return nil, classifiedError{ErrInvalidBatch, cause}
		}
		chunks[n] = chunkValue{ref: item.Ref, vector: value}
	}
	return chunks, nil
}

// applyMutation serializes a document mutation with commits and compaction.
// It runs apply with indexFieldsMu held.
func (i Index) applyMutation(ctx context.Context, apply func() error) error {
	if err := i.acquireWriter(ctx); err != nil {
		return err
	}
	defer i.releaseWriter()
	if err := ctx.Err(); err != nil {
		return err
	}
	i.state.indexFieldsMu.Lock()
	defer i.state.indexFieldsMu.Unlock()
	return apply()
}

func (i Index) addDocument(docID document.ID, chunks []chunkValue) error {
	if _, exists := i.state.documents[docID]; exists {
		return fmt.Errorf("%w: %q", ErrDocumentExists, docID)
	}
	return i.replaceVersion(docID, chunks, documentVectors{})
}

func (i Index) replaceDocument(docID document.ID, chunks []chunkValue) error {
	old, exists := i.state.documents[docID]
	if !exists {
		return fmt.Errorf("%w: %q", ErrDocumentNotFound, docID)
	}
	return i.replaceVersion(docID, chunks, old)
}

func (i Index) deleteDocument(docID document.ID) error {
	current, exists := i.state.documents[docID]
	if !exists {
		return fmt.Errorf("%w: %q", ErrDocumentNotFound, docID)
	}
	if i.state.version == IndexVersion(math.MaxUint64) {
		return ErrRevisionExhausted
	}

	publishedIDs, err := i.supersede(current)
	if err != nil {
		return err
	}
	delete(i.state.documents, docID)
	i.state.liveVectorCount -= current.count
	i.state.pending.removals = append(i.state.pending.removals, publishedIDs...)
	i.state.version++
	return nil
}

func (i Index) replaceVersion(docID document.ID, chunks []chunkValue, old documentVectors) error {
	nextLiveCount := i.state.liveVectorCount - old.count + len(chunks)
	if limit := i.state.config.Operational.Capacity.MaxLiveVectors; nextLiveCount > limit {
		return fmt.Errorf("%w: live=%d, MaxLiveVectors=%d", ErrCapacityExceeded, nextLiveCount, limit)
	}
	if i.state.version == IndexVersion(math.MaxUint64) {
		return ErrRevisionExhausted
	}

	version, err := i.allocateDocumentVectors(len(chunks))
	if err != nil {
		return err
	}
	publishedOldIDs, err := i.supersede(old)
	if err != nil {
		return err
	}

	for n, item := range chunks {
		id := version.vectorID(n)
		i.state.pending.additions = append(i.state.pending.additions, pendingVector{
			row:    vectorRow{VectorID: id, Chunk: item.ref},
			vector: item.vector,
		})
	}

	i.state.documents[docID] = version
	i.state.pending.removals = append(i.state.pending.removals, publishedOldIDs...)
	i.state.liveVectorCount = nextLiveCount
	i.state.maxAllocatedVectorID = version.vectorID(version.count - 1)
	i.state.version++
	return nil
}

// supersede removes an unpublished document version from pending additions.
// For a committed version it returns IDs that must be marked stale on Commit.
func (i Index) supersede(version documentVectors) ([]VectorID, error) {
	if version.count == 0 {
		return nil, nil
	}

	_, published := i.state.locations.get(version.first)
	for n := 1; n < version.count; n++ {
		_, currentPublished := i.state.locations.get(version.vectorID(n))
		if currentPublished != published {
			return nil, ErrInternalState
		}
	}
	if published {
		ids := make([]VectorID, version.count)
		for n := range ids {
			ids[n] = version.vectorID(n)
		}
		return ids, nil
	}

	additions := i.state.pending.additions
	start := sort.Search(len(additions), func(n int) bool {
		return additions[n].row.VectorID >= version.first
	})
	end := start + version.count
	if end > len(additions) {
		return nil, ErrInternalState
	}
	for n := range version.count {
		if additions[start+n].row.VectorID != version.vectorID(n) {
			return nil, ErrInternalState
		}
	}
	copy(additions[start:], additions[end:])
	clear(additions[len(additions)-version.count:])
	i.state.pending.additions = additions[:len(additions)-version.count]
	return nil, nil
}

func (i Index) allocateDocumentVectors(count int) (documentVectors, error) {
	if count <= 0 || uint64(count) > math.MaxUint64-uint64(i.state.maxAllocatedVectorID) {
		return documentVectors{}, ErrVectorIDExhausted
	}
	first := i.state.maxAllocatedVectorID + 1
	if first == 0 {
		return documentVectors{}, ErrVectorIDExhausted
	}
	return documentVectors{first: first, count: count}, nil
}

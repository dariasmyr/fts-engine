package index

import (
	"context"
	"crypto/rand"
	"fmt"
	"sync"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Index owns in-memory staged document mutations and one immutable committed view.
// AddDocument, ReplaceDocument, and DeleteDocument only stage changes. Commit
// builds an HNSW segment and makes all staged changes searchable atomically.
// Index performs no persistence I/O; use package semanticpersist for durable
// storage.
type Index struct {
	// mutationGate serializes staging, commit, and compaction. It is a channel
	// rather than sync.Mutex so callers can stop waiting through context.
	mutationGate chan struct{}
	stateMu      sync.RWMutex

	id     IndexID
	config Config
	spec   vector.Spec

	// Mutable fields below are guarded by stateMu.
	version IndexVersion
	pending pendingBatch
	view    *IndexView

	documents map[fts.DocID]documentVectors
	locations locationTable

	liveVectorCount      int
	maxAllocatedVectorID VectorID
	nextSegmentID        SegmentID
}

// New constructs an empty in-memory semantic index.
func New(config Config) (*Index, error) {
	config, err := config.NormalizeForNew()
	if err != nil {
		return nil, err
	}
	spec, err := vector.NewSpec(config.Dimensions, config.Metric)
	if err != nil {
		return nil, ErrInvalidConfig
	}
	hnswConfig := config.hnswConfig()

	view, err := newIndexView(
		context.Background(),
		0,
		nil,
		spec,
		config.Operational.Search,
		hnswConfig.Search,
	)
	if err != nil {
		return nil, err
	}
	var id IndexID
	if _, err := rand.Read(id[:]); err != nil {
		return nil, fmt.Errorf("semantic: generate index ID: %w", err)
	}
	return &Index{
		mutationGate:  make(chan struct{}, 1),
		id:            id,
		config:        config,
		spec:          spec,
		view:          view,
		nextSegmentID: 1,
		documents:     make(map[fts.DocID]documentVectors),
		locations:     make(locationTable),
	}, nil
}

// Config returns the static vector index configuration.
func (i *Index) Config() Config { return i.config }

// ID returns the immutable identity of the index lineage.
func (i *Index) ID() IndexID { return i.id }

// AddDocument validates, copies, prepares, and stages one document's raw chunk
// embeddings in memory. It never retains caller-owned embedding buffers and is
// invisible to search until Commit. It performs no persistence I/O.
func (i *Index) AddDocument(ctx context.Context, docID fts.DocID, batch []ChunkEmbedding) error {
	chunks, err := i.prepareBatch(ctx, docID, batch)
	if err != nil {
		return err
	}
	err = i.applyMutation(ctx, func() error {
		return i.addDocument(docID, chunks)
	})
	if err == ErrDocumentExists {
		return fmt.Errorf("%w: %s", err, docID)
	}
	return err
}

// ReplaceDocument stages an in-memory replacement for the current document
// version. It performs no persistence I/O.
func (i *Index) ReplaceDocument(ctx context.Context, docID fts.DocID, batch []ChunkEmbedding) error {
	chunks, err := i.prepareBatch(ctx, docID, batch)
	if err != nil {
		return err
	}
	err = i.applyMutation(ctx, func() error {
		return i.replaceDocument(docID, chunks)
	})
	if err == ErrDocumentNotFound {
		return fmt.Errorf("%w: %s", err, docID)
	}
	return err
}

// DeleteDocument stages an in-memory deletion. The committed view is unchanged
// until Commit. It performs no persistence I/O.
func (i *Index) DeleteDocument(ctx context.Context, docID fts.DocID) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if docID == "" {
		return ErrInvalidDocID
	}
	err := i.applyMutation(ctx, func() error {
		return i.deleteDocument(docID)
	})
	if err == ErrDocumentNotFound {
		return fmt.Errorf("%w: %s", err, docID)
	}
	return err
}

// View returns the current in-memory committed immutable view. Pending
// mutations are intentionally not included.
func (i *Index) View() *IndexView {
	i.stateMu.RLock()
	view := i.view
	i.stateMu.RUnlock()
	return view
}

// DocumentIDs returns each document in the current committed view exactly once.
// Pending mutations are intentionally excluded. The order is unspecified.
func (i *Index) DocumentIDs(ctx context.Context) ([]fts.DocID, error) {
	view, err := i.viewForRead(ctx)
	if err != nil {
		return nil, err
	}
	return view.DocumentIDs(ctx)
}

func (i *Index) viewForRead(ctx context.Context) (*IndexView, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return i.View(), nil
}

type chunkValue struct {
	ref    Ref
	vector vector.Value
}

func (i *Index) prepareBatch(ctx context.Context, docID fts.DocID, batch []ChunkEmbedding) ([]chunkValue, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(batch) == 0 || len(batch) > i.config.Operational.Ingestion.MaxChunksPerDocument {
		return nil, ErrInvalidBatch
	}
	if docID == "" {
		return nil, ErrInvalidDocID
	}
	if !utf8.ValidString(string(docID)) {
		return nil, fmt.Errorf("%w: %w", ErrInvalidDocID, ErrInvalidUTF8)
	}
	seenChunks := make(map[ChunkID]struct{}, len(batch))
	chunks := make([]chunkValue, len(batch))
	for n, item := range batch {
		if err := contextcheck.PeriodicError(ctx, n); err != nil {
			return nil, err
		}
		if err := item.Ref.ValidateMetadata(); err != nil {
			return nil, fmt.Errorf("%w: chunk %d metadata: %w", ErrInvalidBatch, n, err)
		}
		if item.Ref.DocID != docID {
			return nil, ErrInvalidBatch
		}
		if _, exists := seenChunks[item.Ref.ID]; exists {
			return nil, ErrInvalidBatch
		}
		seenChunks[item.Ref.ID] = struct{}{}
		value, err := i.spec.Prepare(item.Embedding)
		if err != nil {
			return nil, err
		}
		chunks[n] = chunkValue{ref: item.Ref, vector: value}
	}
	return chunks, nil
}

// Statistics summarizes the index's in-memory document and vector counts.
type Statistics struct {
	Documents       int
	Segments        int
	PhysicalVectors int
	LiveVectors     int
	StaleVectors    int
	// MaxAllocatedVectorID never decreases after replacement, deletion, or compaction.
	MaxAllocatedVectorID VectorID
}

func (i *Index) physicalVectorCountLocked() int {
	count := len(i.pending.additions)
	if i.view != nil {
		for _, view := range i.view.segments {
			count += view.segment.len()
		}
	}
	return count
}

func (i *Index) Statistics() Statistics {
	i.stateMu.RLock()
	defer i.stateMu.RUnlock()
	physical := i.physicalVectorCountLocked()
	segmentCount := 0
	if i.view != nil {
		segmentCount = len(i.view.segments)
	}
	return Statistics{
		Documents:            len(i.documents),
		Segments:             segmentCount,
		PhysicalVectors:      physical,
		LiveVectors:          i.liveVectorCount,
		StaleVectors:         physical - i.liveVectorCount,
		MaxAllocatedVectorID: i.maxAllocatedVectorID,
	}
}

func (i *Index) lockMutations(ctx context.Context) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case i.mutationGate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			i.unlockMutations()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (i *Index) unlockMutations() { <-i.mutationGate }

// Search queries the current in-memory committed view. It performs no
// persistence I/O.
func (i *Index) Search(
	ctx context.Context,
	queries [][]float32,
	k int,
	config QueryConfig,
) (DocumentSearchResult, error) {
	if ctx == nil {
		return DocumentSearchResult{}, vector.ErrNilContext
	}

	view, err := i.viewForRead(ctx)
	if err != nil {
		return DocumentSearchResult{}, err
	}

	return view.Search(ctx, queries, k, config)
}

// ValidateSearchRequest checks request-local search budgets without executing a search.
func (i *Index) ValidateSearchRequest(ctx context.Context, k int, config QueryConfig) error {
	view, err := i.viewForRead(ctx)
	if err != nil {
		return err
	}
	return view.validateSearchLimits(ctx, k, config)
}

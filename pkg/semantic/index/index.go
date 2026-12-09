package index

import (
	"context"
	"crypto/rand"
	"fmt"
	"sync"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Index owns in-memory staged document mutations and one immutable committed view.
// AddDocument, ReplaceDocument, and DeleteDocument only stage changes. Commit
// builds an HNSW segment and makes all staged changes searchable atomically.
// Index performs no persistence I/O; use pkg/semantic/persistence for durable
// storage.
type Index struct {
	// writerGate serializes staging, commit, and compaction. It is a channel
	// rather than sync.Mutex so callers can stop waiting through context.
	writerGate chan struct{}
	indexFieldsMu      sync.RWMutex

	id     IndexID
	config Config
	spec   vector.Spec

	// Mutable fields below are guarded by indexFieldsMu.
	version IndexVersion
	pending pendingBatch
	view    *IndexView

	documents map[document.ID]documentVectors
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
		writerGate:  make(chan struct{}, 1),
		id:            id,
		config:        config,
		spec:          spec,
		view:          view,
		nextSegmentID: 1,
		documents:     make(map[document.ID]documentVectors),
		locations:     make(locationTable),
	}, nil
}

// Config returns the static vector index configuration.
func (i *Index) Config() Config { return i.config }

// ID returns the immutable identity of the index lineage.
func (i *Index) ID() IndexID { return i.id }

// View returns the current in-memory committed immutable view. Pending
// mutations are intentionally not included.
func (i *Index) View() *IndexView {
	i.indexFieldsMu.RLock()
	view := i.view
	i.indexFieldsMu.RUnlock()
	return view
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
	i.indexFieldsMu.RLock()
	defer i.indexFieldsMu.RUnlock()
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

func (i *Index) acquireWriter(ctx context.Context) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case i.writerGate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			i.releaseWriter()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (i *Index) releaseWriter() { <-i.writerGate }

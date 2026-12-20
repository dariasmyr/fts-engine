package index

import (
	"context"
	"crypto/rand"
	"fmt"
	"sync"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Index is a copyable handle. Copies share pending mutations, the committed
// view and the binding to the same Store, if any. The zero value is invalid.
// AddDocument, ReplaceDocument, and DeleteDocument only stage changes. Commit
// builds an HNSW segment and makes all staged changes searchable atomically.
// Search always uses RAM, including when a Store is bound.
type Index struct {
	state *indexState
}

type indexState struct {
	// writerGate serializes staging, commit, and compaction. It is a channel
	// rather than sync.Mutex so callers can stop waiting through context.
	writerGate    chan struct{}
	indexFieldsMu sync.RWMutex

	id          IndexID
	config      Config
	spec        vector.Spec
	persistence storageWriter

	// Mutable fields below are guarded by indexFieldsMu.
	version IndexVersion
	pending pendingBatch
	view    *IndexView

	documents map[document.ID]documentVectors
	locations locationTable

	committedDocuments   int
	liveVectorCount      int
	maxAllocatedVectorID VectorID
	committedMaxVectorID VectorID
	nextSegmentID        SegmentID
}

// New constructs an empty in-memory index. Use [Create] or [Open] for durable writes.
func New(config Config) (Index, error) {
	config, err := config.NormalizeForNew()
	if err != nil {
		return Index{}, err
	}
	spec, err := vector.NewSpec(config.Dimensions)
	if err != nil {
		return Index{}, classifiedError{ErrInvalidConfig, err}
	}
	var id IndexID
	if _, err := rand.Read(id[:]); err != nil {
		return Index{}, fmt.Errorf("generate index ID: %w", err)
	}
	return newCommittedIndex(context.Background(), indexRevision{ID: id, Config: config, NextSegmentID: 1},
		spec, nil, make(map[document.ID]documentVectors), make(locationTable))
}

// Config returns the static vector index configuration.
func (i Index) Config() Config {
	if i.state == nil {
		return Config{}
	}
	return i.state.config
}

// ID returns the immutable identity of the index lineage.
func (i Index) ID() IndexID {
	if i.state == nil {
		return IndexID{}
	}
	return i.state.id
}

// View returns a new handle to the current committed state, excluding pending mutations.
func (i Index) View() *IndexView {
	// Share immutable segments, but never expose the published view pointer.
	current := i.currentView()
	if current == nil {
		return nil
	}
	view := *current
	return &view
}

func (i Index) currentView() *IndexView {
	if i.state == nil {
		return nil
	}
	i.state.indexFieldsMu.RLock()
	view := i.state.view
	i.state.indexFieldsMu.RUnlock()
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

func (i Index) committedPhysicalVectorCountLocked() int {
	count := 0
	if i.state.view != nil {
		for _, view := range i.state.view.segments {
			count += view.segment.len()
		}
	}
	return count
}

func (i Index) Statistics() Statistics {
	if i.state == nil {
		return Statistics{}
	}
	i.state.indexFieldsMu.RLock()
	defer i.state.indexFieldsMu.RUnlock()
	physical := i.committedPhysicalVectorCountLocked() + len(i.state.pending.additions)
	segmentCount := 0
	if i.state.view != nil {
		segmentCount = len(i.state.view.segments)
	}
	return Statistics{
		Documents:            len(i.state.documents),
		Segments:             segmentCount,
		PhysicalVectors:      physical,
		LiveVectors:          i.state.liveVectorCount,
		StaleVectors:         physical - i.state.liveVectorCount,
		MaxAllocatedVectorID: i.state.maxAllocatedVectorID,
	}
}

func (i Index) acquireWriter(ctx context.Context) error {
	if i.state == nil {
		return fmt.Errorf("%w: uninitialized index", ErrInvalidConfig)
	}
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case i.state.writerGate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			i.releaseWriter()
			return err
		}
		if i.state.persistence != nil {
			if err := i.state.persistence.checkWritable(); err != nil {
				i.releaseWriter()
				return err
			}
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (i Index) releaseWriter() { <-i.state.writerGate }

// CommittedStatistics returns searchable counts and whether a commit is
// pending, including allocation-only changes. Both describe the same view.
func (i Index) CommittedStatistics() (Statistics, bool) {
	if i.state == nil {
		return Statistics{}, false
	}
	i.state.indexFieldsMu.RLock()
	defer i.state.indexFieldsMu.RUnlock()
	physical := i.committedPhysicalVectorCountLocked()
	return Statistics{
		Documents:            i.state.committedDocuments,
		Segments:             len(i.state.view.segments),
		PhysicalVectors:      physical,
		LiveVectors:          i.state.view.liveCount,
		StaleVectors:         physical - i.state.view.liveCount,
		MaxAllocatedVectorID: i.state.committedMaxVectorID,
	}, i.hasPendingChanges()
}

// The caller holds indexFieldsMu or the writer gate.
func (i Index) hasPendingChanges() bool {
	return i.state.version != i.state.view.version || !i.state.pending.empty() || i.state.maxAllocatedVectorID != i.state.committedMaxVectorID
}

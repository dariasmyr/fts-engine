package index

import (
	"context"
	"math"
	"sort"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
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
	row    VectorRow
	vector vector.Value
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

// applyMutation serializes a document mutation with commits and compaction.
// It runs apply with stateMu held.
func (i *Index) applyMutation(ctx context.Context, apply func() error) error {
	if err := i.lockMutations(ctx); err != nil {
		return err
	}
	defer i.unlockMutations()
	if err := ctx.Err(); err != nil {
		return err
	}
	i.stateMu.Lock()
	defer i.stateMu.Unlock()
	return apply()
}

func (i *Index) addDocument(docID fts.DocID, chunks []chunkValue) error {
	if _, exists := i.documents[docID]; exists {
		return ErrDocumentExists
	}
	return i.replaceVersion(docID, chunks, documentVectors{})
}

func (i *Index) replaceDocument(docID fts.DocID, chunks []chunkValue) error {
	old, exists := i.documents[docID]
	if !exists {
		return ErrDocumentNotFound
	}
	return i.replaceVersion(docID, chunks, old)
}

func (i *Index) deleteDocument(docID fts.DocID) error {
	current, exists := i.documents[docID]
	if !exists {
		return ErrDocumentNotFound
	}
	if i.version == IndexVersion(math.MaxUint64) {
		return ErrRevisionExhausted
	}

	publishedIDs, err := i.supersede(current)
	if err != nil {
		return err
	}
	delete(i.documents, docID)
	i.liveVectorCount -= current.count
	i.pending.removals = append(i.pending.removals, publishedIDs...)
	i.version++
	return nil
}

func (i *Index) replaceVersion(docID fts.DocID, chunks []chunkValue, old documentVectors) error {
	nextLiveCount := i.liveVectorCount - old.count + len(chunks)
	if nextLiveCount > i.config.Operational.Capacity.MaxLiveVectors {
		return ErrCapacityExceeded
	}
	if i.version == IndexVersion(math.MaxUint64) {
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
		i.pending.additions = append(i.pending.additions, pendingVector{
			row:    VectorRow{VectorID: id, Chunk: item.ref},
			vector: item.vector,
		})
	}

	i.documents[docID] = version
	i.pending.removals = append(i.pending.removals, publishedOldIDs...)
	i.liveVectorCount = nextLiveCount
	i.maxAllocatedVectorID = version.vectorID(version.count - 1)
	i.version++
	return nil
}

// supersede removes an unpublished document version from pending additions.
// For a committed version it returns IDs that must be marked stale on Commit.
func (i *Index) supersede(version documentVectors) ([]VectorID, error) {
	if version.count == 0 {
		return nil, nil
	}

	_, published := i.locations.get(version.first)
	for n := 1; n < version.count; n++ {
		_, currentPublished := i.locations.get(version.vectorID(n))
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

	additions := i.pending.additions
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
	i.pending.additions = additions[:len(additions)-version.count]
	return nil, nil
}

func (i *Index) allocateDocumentVectors(count int) (documentVectors, error) {
	if count <= 0 || uint64(count) > math.MaxUint64-uint64(i.maxAllocatedVectorID) {
		return documentVectors{}, ErrVectorIDExhausted
	}
	first := i.maxAllocatedVectorID + 1
	if first == 0 {
		return documentVectors{}, ErrVectorIDExhausted
	}
	return documentVectors{first: first, count: count}, nil
}

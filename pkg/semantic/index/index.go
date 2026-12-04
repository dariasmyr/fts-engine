package index

import (
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"sort"
	"sync"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"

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
		mutationGate:  make(chan struct{}, 1),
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

// AddDocument validates, copies, prepares, and stages one document's raw chunk
// embeddings in memory. It never retains caller-owned embedding buffers and is
// invisible to search until Commit. It performs no persistence I/O.
func (i *Index) AddDocument(ctx context.Context, docID document.ID, batch []ChunkEmbedding) error {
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
func (i *Index) ReplaceDocument(ctx context.Context, docID document.ID, batch []ChunkEmbedding) error {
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
func (i *Index) DeleteDocument(ctx context.Context, docID document.ID) error {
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
func (i *Index) DocumentIDs(ctx context.Context) ([]document.ID, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return i.View().DocumentIDs(ctx)
}

type chunkValue struct {
	ref    Ref
	vector vector.Value
}

func (i *Index) prepareBatch(ctx context.Context, docID document.ID, batch []ChunkEmbedding) ([]chunkValue, error) {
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

	if err := ctx.Err(); err != nil {
		return DocumentSearchResult{}, err
	}
	return i.View().Search(ctx, queries, k, config)
}

// ValidateSearchRequest checks request-local search budgets without executing a search.
func (i *Index) ValidateSearchRequest(ctx context.Context, k int, config QueryConfig) error {
	_, err := resolveSearchRequest(ctx, k, config, i.config.Operational.Search, i.config.Operational.SearchDefaults)
	return err
}

// Commit publishes the pending batch in memory. It performs no persistence
// I/O itself. An optional BeforePublish callback may establish an external
// commit point. If it returns an error, the previous view remains searchable
// and the batch stays pending for retry. Commit accepts at most one non-nil
// callback.
//
// After the callback returns nil, publication cannot be canceled or fail.
// Searches continue against the previous immutable view until publication.
func (i *Index) Commit(ctx context.Context, beforePublish ...BeforePublish) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if len(beforePublish) > 1 || (len(beforePublish) == 1 && beforePublish[0] == nil) {
		return ErrInvalidConfig
	}
	if err := i.lockMutations(ctx); err != nil {
		return err
	}
	defer i.unlockMutations()

	candidate, err := i.prepareCommitCandidate(ctx)
	if err != nil {
		return err
	}
	var callback BeforePublish
	if len(beforePublish) != 0 {
		callback = beforePublish[0]
	}
	return i.acceptCandidate(ctx, candidate, callback)
}

// PrepareCommit prepares pending mutations for external persistence. On success
// the caller owns the mutation gate and must defer Close on the returned change.
func (i *Index) PrepareCommit(ctx context.Context) (PreparedChange, error) {
	if err := i.lockMutations(ctx); err != nil {
		return PreparedChange{}, err
	}
	candidate, err := i.prepareCommitCandidate(ctx)
	if err != nil {
		i.unlockMutations()
		return PreparedChange{}, err
	}
	return i.preparePublication(ctx, candidate)
}

// PrepareCompaction selects and prepares under one mutation gate. A policy
// with no candidate returns nil, nil and releases the gate. A manual no-op
// returns a persistable snapshot. Defer Close on every non-nil change.
// BeforePublish belongs to Compact, not to this explicit publication API.
func (i *Index) PrepareCompaction(ctx context.Context, opts CompactOptions) (*PreparedChange, error) {
	if opts.BeforePublish != nil {
		return nil, ErrInvalidConfig
	}
	if err := i.lockMutations(ctx); err != nil {
		return nil, err
	}
	plan, err := i.planCommittedCompaction(ctx, opts)
	if err != nil {
		i.unlockMutations()
		return nil, err
	}
	if opts.Policy != nil && plan.start == plan.end {
		i.unlockMutations()
		return nil, nil
	}
	candidate, err := i.prepareCompactCandidate(ctx, plan)
	if err != nil {
		i.unlockMutations()
		return nil, err
	}
	change, err := i.preparePublication(ctx, candidate)
	if err != nil {
		return nil, err
	}
	return &change, nil
}

// On failure release the gate; on success transfer it to the caller.
func (i *Index) preparePublication(ctx context.Context, candidate stateCandidate) (PreparedChange, error) {
	if err := i.validateCandidate(candidate); err != nil {
		i.unlockMutations()
		return PreparedChange{}, err
	}
	snapshot, err := i.snapshotCandidate(ctx, candidate)
	if err != nil {
		i.unlockMutations()
		return PreparedChange{}, err
	}
	return PreparedChange{Snapshot: snapshot, publication: &publication{index: i, candidate: candidate}}, nil
}

// acceptCandidate is shared by commit and compaction. The caller holds the
// mutation gate from preparation through publication.
func (i *Index) acceptCandidate(ctx context.Context, candidate stateCandidate, beforePublish BeforePublish) error {
	// Validation boundary: reject any mismatch between the prepared candidate
	// and the mutable state before invoking a callback with external side effects.
	if err := i.validateCandidate(candidate); err != nil {
		return err
	}
	if beforePublish != nil {
		snapshot, err := i.snapshotCandidate(ctx, candidate)
		if err != nil {
			return err
		}
		if err := beforePublish(snapshot); err != nil {
			return err
		}
	} else if err := ctx.Err(); err != nil {
		return err
	}

	// State transition: after acceptance, the in-memory publish cannot be
	// canceled or fail without diverging from the externally committed state.
	i.publishToMemory(candidate)
	return nil
}

func (i *Index) prepareCommitCandidate(ctx context.Context) (stateCandidate, error) {
	state, err := i.captureCommitState(ctx)
	if err != nil {
		return stateCandidate{}, err
	}
	if state.version == state.base.version {
		return stateCandidate{
			preconditions: state.candidatePreconditions,
			view:          state.base,
			nextSegmentID: state.segmentID,
			locations:     state.locations,
			resetPending:  true,
		}, nil
	}
	if len(state.pending.additions) > 0 && state.segmentID == SegmentID(math.MaxUint64) {
		return stateCandidate{}, ErrSegmentIDExhausted
	}
	hnswConfig := i.config.hnswConfig()
	pendingSegment, err := buildPendingSegment(
		ctx,
		state.segmentID,
		state.pending.additions,
		i.spec,
		hnswConfig,
	)
	if err != nil {
		return stateCandidate{}, err
	}
	view, locations, err := buildCommittedView(
		ctx,
		state.base,
		state.locations,
		state.pending.removals,
		pendingSegment,
		state.version,
	)
	if err != nil {
		return stateCandidate{}, err
	}
	nextSegmentID := state.segmentID
	if pendingSegment != nil {
		nextSegmentID++
	}
	view, locations, nextSegmentID, err = enforceCapacity(ctx, view, locations, nextSegmentID, i.config.Operational.Capacity, hnswConfig)
	if err != nil {
		return stateCandidate{}, err
	}
	return stateCandidate{
		preconditions: state.candidatePreconditions,
		view:          view,
		locations:     locations,
		nextSegmentID: nextSegmentID,
		resetPending:  true,
	}, nil
}

func (i *Index) captureCommitState(ctx context.Context) (commitState, error) {
	if err := ctx.Err(); err != nil {
		return commitState{}, err
	}
	i.stateMu.RLock()
	defer i.stateMu.RUnlock()

	return commitState{
		candidatePreconditions: i.candidatePreconditionsLocked(),
		pending: pendingBatch{
			additions: append([]pendingVector(nil), i.pending.additions...),
			removals:  append([]VectorID(nil), i.pending.removals...),
		},
		locations: i.locations,
	}, nil
}

func (i *Index) snapshotCandidate(
	ctx context.Context,
	candidate stateCandidate,
) (Snapshot, error) {
	preconditions := candidate.preconditions
	revision := Revision{ID: i.id, Config: i.config, IndexVersion: preconditions.version,
		MaxAllocatedVectorID: preconditions.maxAllocatedVectorID, NextSegmentID: candidate.nextSegmentID}
	return snapshotRevision(ctx, revision, candidate.view)
}

// candidatePreconditionsLocked captures the mutable state that must still
// match when a prepared view is published. The caller must hold stateMu.
func (i *Index) candidatePreconditionsLocked() candidatePreconditions {
	return candidatePreconditions{
		version:              i.version,
		segmentID:            i.nextSegmentID,
		maxAllocatedVectorID: i.maxAllocatedVectorID,
		base:                 i.view,
	}
}

func (i *Index) validateCandidate(candidate stateCandidate) error {
	if candidate.view == nil || candidate.locations == nil || len(candidate.locations) != candidate.view.liveCount {
		return ErrInternalState
	}
	i.stateMu.RLock()
	defer i.stateMu.RUnlock()
	if candidate.preconditions.version != i.version ||
		candidate.preconditions.segmentID != i.nextSegmentID ||
		candidate.preconditions.maxAllocatedVectorID != i.maxAllocatedVectorID ||
		candidate.preconditions.base != i.view {
		return ErrInternalState
	}
	return nil
}

// publishToMemory is non-failing after validation while the caller continues
// to hold the mutation gate.
func (i *Index) publishToMemory(candidate stateCandidate) {
	i.stateMu.Lock()
	defer i.stateMu.Unlock()
	i.view = candidate.view
	i.locations = candidate.locations
	if candidate.resetPending {
		i.pending.reset()
	}
	i.nextSegmentID = candidate.nextSegmentID
}

// Compact applies a manual range or policy to the current committed view.
// On success the selection describes the input range in view order, including
// for a manual no-op. On error the selection is zero and the view is unchanged.
func (i *Index) Compact(ctx context.Context, opts CompactOptions) (CompactionSelection, error) {
	if err := i.lockMutations(ctx); err != nil {
		return CompactionSelection{}, err
	}
	defer i.unlockMutations()
	plan, err := i.planCommittedCompaction(ctx, opts)
	if err != nil {
		return CompactionSelection{}, err
	}
	if opts.Policy != nil && plan.start == plan.end {
		return CompactionSelection{SegmentIDs: []SegmentID{}}, nil
	}
	selection := plan.selection()
	if plan.noChange() && opts.BeforePublish == nil {
		return selection, nil
	}
	candidate, err := i.prepareCompactCandidate(ctx, plan)
	if err != nil {
		return CompactionSelection{}, err
	}
	if err := i.acceptCandidate(ctx, candidate, opts.BeforePublish); err != nil {
		return CompactionSelection{}, err
	}
	return selection, nil
}

// The caller holds the mutation gate from planning through publication.
func (i *Index) planCommittedCompaction(ctx context.Context, opts CompactOptions) (compactionPlan, error) {
	if opts.Policy != nil && opts.SegmentIDs != nil {
		return compactionPlan{}, ErrInvalidConfig
	}
	view := i.View()
	if i.version != view.version {
		return compactionPlan{}, ErrPendingMutations
	}
	if opts.Policy != nil {
		return selectCompaction(ctx, view, *opts.Policy)
	}
	return planCompaction(ctx, view, opts.SegmentIDs)
}

func (i *Index) prepareCompactCandidate(ctx context.Context, plan compactionPlan) (stateCandidate, error) {
	i.stateMu.RLock()
	preconditions := i.candidatePreconditionsLocked()
	locations := i.locations
	i.stateMu.RUnlock()
	view := preconditions.base
	compactedView, locations, nextSegmentID, err := compactView(
		ctx, view, locations, plan, preconditions.segmentID, i.config.hnswConfig(),
	)
	if err != nil {
		return stateCandidate{}, err
	}

	if err := ctx.Err(); err != nil {
		return stateCandidate{}, err
	}
	return stateCandidate{
		preconditions: preconditions,
		view:          compactedView,
		locations:     locations,
		nextSegmentID: nextSegmentID,
	}, nil
}

// SelectCompaction previews one maintenance pass on the current committed view.
// Pending changes are ignored. Compact selects again under the mutation gate.
func (i *Index) SelectCompaction(ctx context.Context, policy CompactionPolicy) (CompactionSelection, error) {
	if ctx == nil {
		return CompactionSelection{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return CompactionSelection{}, err
	}
	plan, err := selectCompaction(ctx, i.View(), policy)
	if err != nil {
		return CompactionSelection{}, err
	}
	return plan.selection(), nil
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

func (i *Index) addDocument(docID document.ID, chunks []chunkValue) error {
	if _, exists := i.documents[docID]; exists {
		return ErrDocumentExists
	}
	return i.replaceVersion(docID, chunks, documentVectors{})
}

func (i *Index) replaceDocument(docID document.ID, chunks []chunkValue) error {
	old, exists := i.documents[docID]
	if !exists {
		return ErrDocumentNotFound
	}
	return i.replaceVersion(docID, chunks, old)
}

func (i *Index) deleteDocument(docID document.ID) error {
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

func (i *Index) replaceVersion(docID document.ID, chunks []chunkValue, old documentVectors) error {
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

// Snapshot returns the committed state, rejecting pending mutations. Physical
// indexes are shared; rows and liveness are detached from the searchable view.
func (i *Index) Snapshot(ctx context.Context) (Snapshot, error) {
	if ctx == nil {
		return Snapshot{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}
	i.stateMu.RLock()
	// Validation boundary: a standalone save never changes search visibility.
	// It therefore rejects state that still requires Commit.
	if !i.pending.empty() || i.version != i.view.version {
		i.stateMu.RUnlock()
		return Snapshot{}, ErrPendingMutations
	}

	view := i.view
	revision := Revision{ID: i.id, Config: i.config, IndexVersion: i.version, MaxAllocatedVectorID: i.maxAllocatedVectorID, NextSegmentID: i.nextSegmentID}
	i.stateMu.RUnlock()
	return snapshotRevision(ctx, revision, view)
}

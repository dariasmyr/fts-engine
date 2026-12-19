package persistence

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// CreateOptions fixes storage limits and optional model provenance.
type CreateOptions struct {
	Limits   Limits
	Pipeline *encoding.PipelineContract
}

// OpenOptions selects an in-memory representation and optional model check.
type OpenOptions struct {
	Limits         Limits
	Representation vector.Representation
	ExpectedModel  *embedding.Model
}

// StoreState describes local write eligibility. Only StoreReady permits writes.
type StoreState uint8

const (
	StoreReady StoreState = iota + 1
	StoreStale
	StoreIndeterminate
)

// StoreStatus reports the last confirmed generation, even after an uncertain save.
type StoreStatus struct {
	State      StoreState
	Generation Generation
}

// Store owns one writable index. Locks are operation-scoped; no Close is needed.
// Do not copy a Store. Reopen after stale or indeterminate writes.
type Store struct {
	root string
	cfg  settings
	idx  *index.Index
	info StoredInfo
	// After Open/Create only the bound Index's writer gate accesses this cache.
	cache *segmentCache

	mu     sync.Mutex
	status StoreStatus
}

// A cache hit skips graph re-encoding, never verification of the files.
type segmentCache struct {
	root     os.FileInfo
	manifest manifestcodec.FileRef
	segments map[index.SegmentID]cachedSegment
}

type cachedSegment struct {
	identity hnsw.Identity
	ref      manifestcodec.SegmentRef
}

// Both slices follow snapshot order. Keep only weak identities and file refs.
func newSegmentCache(root os.FileInfo, manifest manifestcodec.FileRef, segments []index.SegmentSnapshot, refs []manifestcodec.SegmentRef) *segmentCache {
	if root == nil || len(segments) == 0 {
		return nil
	}
	entries := make(map[index.SegmentID]cachedSegment, len(segments))
	for i, segment := range segments {
		entries[segment.ID] = cachedSegment{identity: segment.Index.Identity(), ref: refs[i]}
	}
	return &segmentCache{root: root, manifest: manifest, segments: entries}
}

// Index returns the same bound index throughout the lifetime of the store.
func (s *Store) Index() *index.Index { return s.idx }

// Status is local, not a read of CURRENT or an atomic snapshot with the RAM view.
func (s *Store) Status() StoreStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// Contract returns detached disk metadata with the last confirmed locator.
func (s *Store) Contract() StoredInfo {
	info := s.info
	info.Generation = s.Status().Generation
	return info
}

func newStore(ctx context.Context, root string, limits Limits) (*Store, error) {
	cfg, err := loadSettings(ctx, root, limits)
	if err != nil {
		return nil, err
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	return &Store{root: root, cfg: cfg}, nil
}

// Create publishes an empty generation. A root containing generations but
// missing CURRENT requires explicit recovery, not another initialization.
func Create(ctx context.Context, root string, config index.Config, opts CreateOptions) (*Store, error) {
	s, err := newStore(ctx, root, opts.Limits)
	if err != nil {
		return nil, err
	}
	return s.create(ctx, config, opts.Pipeline)
}

func (s *Store) create(ctx context.Context, config index.Config, pipeline *encoding.PipelineContract) (*Store, error) {
	idx, err := index.New(config, index.WithPersistence(indexPersistence{s}))
	if err != nil {
		return nil, err
	}
	snapshot, err := idx.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	s.idx = idx
	s.info = StoredInfo{IndexID: snapshot.Revision.ID, IndexConfig: idx.Config()}
	s.info.IndexConfig.Representation = vector.Float32
	if pipeline != nil {
		s.info.Pipeline, s.info.HasPipeline = *pipeline, true
	}
	g, err := s.writeSnapshot(ctx, snapshot, emptyBase)
	if err != nil {
		return nil, err
	}
	s.status = StoreStatus{State: StoreReady, Generation: g}
	return s, nil
}

func emptyBase(ctx context.Context, d *lockedDirectory, _ Generation, _ index.Revision, _ *encoding.PipelineContract) (storedGeneration, error) {
	_, err := readCurrent(ctx, d.layout, d.limits)
	if err == nil {
		return storedGeneration{}, ErrGenerationExists
	}
	if !errors.Is(err, ErrCurrentMissing) {
		return storedGeneration{}, err
	}
	ids, err := generationIDs(d.layout)
	if err != nil {
		return storedGeneration{}, err
	}
	if len(ids) > 0 {
		return storedGeneration{}, ErrCurrentMissing
	}
	return storedGeneration{}, nil
}

// Open validates and confirms the current generation under one operation lock.
func Open(ctx context.Context, root string, opts OpenOptions) (*Store, error) {
	s, err := newStore(ctx, root, opts.Limits)
	if err != nil {
		return nil, err
	}
	return s.open(ctx, opts)
}

func (s *Store) open(ctx context.Context, opts OpenOptions) (*Store, error) {
	if opts.Representation != vector.Float32 && opts.Representation != vector.Int8 {
		return nil, os.ErrInvalid
	}
	var model embedding.Model
	if opts.ExpectedModel != nil {
		model = *opts.ExpectedModel
		if err := model.Validate(); err != nil {
			return nil, err
		}
	}
	cache, err := withLockedDirectory(s.root, requireExisting, s.cfg, func(d *lockedDirectory) (*segmentCache, error) {
		current, err := readCurrentGeneration(ctx, d.layout, d.limits)
		if err != nil {
			return nil, err
		}
		s.info = current.info()
		if opts.ExpectedModel != nil && (!s.info.HasPipeline || s.info.Pipeline.Model != model) {
			return nil, ErrImmutableConfigMismatch
		}
		idx, cache, err := d.restoreIndex(ctx, current, opts.Representation, index.WithPersistence(indexPersistence{s}))
		if err != nil {
			return nil, err
		}
		if err := d.syncSegments(ctx, current.manifest); err != nil {
			return nil, err
		}
		if err := d.confirmCurrent(ctx, current); err != nil {
			return nil, err
		}
		s.idx = idx
		s.status = StoreStatus{State: StoreReady, Generation: current.locator()}
		return cache, nil
	})
	if err != nil {
		return nil, err
	}
	s.cache = cache
	return s, nil
}

func (s *Store) pipeline() *encoding.PipelineContract {
	if !s.info.HasPipeline {
		return nil
	}
	return &s.info.Pipeline
}

// Only the bound Index may submit snapshots. Its writer gate serializes saves;
// never hold the status lock over disk I/O or call back into Index here.
type indexPersistence struct{ store *Store }

func (p indexPersistence) CheckWritable() error {
	switch p.store.Status().State {
	case StoreReady:
		return nil
	case StoreIndeterminate:
		return ErrIndeterminate
	default:
		return ErrStaleGeneration
	}
}

func (p indexPersistence) Save(ctx context.Context, base index.Revision, snapshot index.Snapshot) error {
	s := p.store
	base.Config.Representation = vector.Float32
	readBase := func(ctx context.Context, d *lockedDirectory, expected Generation, revision index.Revision, pipeline *encoding.PipelineContract) (storedGeneration, error) {
		current, err := readSaveBase(ctx, d, expected, revision, pipeline)
		if err != nil {
			return storedGeneration{}, err
		}
		if current.metadata.Revision != base {
			return storedGeneration{}, ErrStaleGeneration
		}
		return current, nil
	}
	g, err := s.writeSnapshot(ctx, snapshot, readBase)
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case err == nil:
		s.status.Generation = g
	case errors.Is(err, ErrIndeterminate):
		s.status.State = StoreIndeterminate
	case errors.Is(err, ErrStaleGeneration):
		s.status.State = StoreStale
	}
	return err
}

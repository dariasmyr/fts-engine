package index

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// CreateOptions fixes storage limits and optional model provenance.
type CreateOptions struct {
	Limits   Limits
	Pipeline *PipelineContract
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

// Store is a copyable handle to one writable index. Copies share the same
// generation, status and index. The zero value is invalid. Locks are
// operation-scoped; no Close is needed. Reopen after stale or indeterminate writes.
type Store struct {
	state *storeState
}

type storeState struct {
	root string
	cfg  settings
	idx  Index
	info StoredInfo
	// After Open/Create only the bound Index's writer gate accesses this cache.
	cache *segmentCache

	mu     sync.Mutex
	status StoreStatus
}

// A cache hit skips graph re-encoding, never verification of the files.
type segmentCache struct {
	root     os.FileInfo
	manifest binio.FileRef
	segments map[SegmentID]cachedSegment
}

type cachedSegment struct {
	identity hnsw.Identity
	ref      manifestcodec.SegmentRef
}

// Both slices follow snapshot order. Keep only weak identities and file refs.
func newSegmentCache(root os.FileInfo, manifest binio.FileRef, segments []segmentSnapshot, refs []manifestcodec.SegmentRef) *segmentCache {
	if root == nil || len(segments) == 0 {
		return nil
	}
	entries := make(map[SegmentID]cachedSegment, len(segments))
	for i, segment := range segments {
		entries[segment.ID] = cachedSegment{identity: segment.Index.Identity(), ref: refs[i]}
	}
	return &segmentCache{root: root, manifest: manifest, segments: entries}
}

// Index returns a handle to the bound index. Reassigning it cannot rebind the store.
func (s Store) Index() Index {
	if s.state == nil {
		return Index{}
	}
	return s.state.idx
}

// Status is local, not a read of CURRENT or an atomic snapshot with the RAM view.
func (s Store) Status() StoreStatus {
	if s.state == nil {
		return StoreStatus{}
	}
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	return s.state.status
}

// Contract returns detached disk metadata with the last confirmed locator.
func (s Store) Contract() StoredInfo {
	if s.state == nil {
		return StoredInfo{}
	}
	info := s.state.info
	info.Generation = s.Status().Generation
	return info
}

func newStoreState(ctx context.Context, root string, limits Limits) (*storeState, error) {
	cfg, err := loadSettings(ctx, root, limits)
	if err != nil {
		return nil, err
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	return &storeState{root: root, cfg: cfg}, nil
}

// Create publishes an empty generation. A root containing generations but
// missing CURRENT requires explicit recovery, not another initialization.
func Create(ctx context.Context, root string, config Config, opts CreateOptions) (Store, error) {
	s, err := newStoreState(ctx, root, opts.Limits)
	if err != nil {
		return Store{}, err
	}
	return s.create(ctx, config, opts.Pipeline)
}

func (s *storeState) create(ctx context.Context, config Config, pipeline *PipelineContract) (Store, error) {
	idx, err := New(config)
	if err != nil {
		return Store{}, err
	}
	idx.state.persistence = s
	snapshot, err := capture(ctx, idx)
	if err != nil {
		return Store{}, err
	}
	s.idx = idx
	s.info = StoredInfo{IndexID: snapshot.Revision.ID, IndexConfig: idx.Config()}
	s.info.IndexConfig.Representation = vector.Float32
	if pipeline != nil {
		s.info.Pipeline, s.info.HasPipeline = *pipeline, true
	}
	g, err := s.writeSnapshot(ctx, snapshot, emptyBase)
	if err != nil {
		return Store{}, err
	}
	s.status = StoreStatus{State: StoreReady, Generation: g}
	return Store{state: s}, nil
}

func emptyBase(ctx context.Context, d *lockedDirectory, _ Generation, _ indexRevision, _ *PipelineContract) (storedGeneration, error) {
	_, err := readCurrent(ctx, d.layout, d.limits)
	if err == nil {
		return storedGeneration{}, ErrGenerationExists
	}
	if !errors.Is(err, ErrCurrentMissing) {
		return storedGeneration{}, err
	}
	ids, err := d.layout.GenerationIDs()
	if err != nil {
		return storedGeneration{}, err
	}
	if len(ids) > 0 {
		return storedGeneration{}, ErrCurrentMissing
	}
	return storedGeneration{}, nil
}

// Open validates and confirms the current generation under one operation lock.
func Open(ctx context.Context, root string, opts OpenOptions) (Store, error) {
	s, err := newStoreState(ctx, root, opts.Limits)
	if err != nil {
		return Store{}, err
	}
	return s.open(ctx, opts)
}

func (s *storeState) open(ctx context.Context, opts OpenOptions) (Store, error) {
	if opts.Representation != vector.Float32 && opts.Representation != vector.Int8 {
		return Store{}, fmt.Errorf("%w: unknown vector representation %d", os.ErrInvalid, opts.Representation)
	}
	var model embedding.Model
	if opts.ExpectedModel != nil {
		model = *opts.ExpectedModel
		if err := model.Validate(); err != nil {
			return Store{}, err
		}
	}
	cache, err := withLockedDirectory(s.root, requireExisting, s.cfg, func(d *lockedDirectory) (*segmentCache, error) {
		current, err := readCurrentGeneration(ctx, d.layout, d.limits)
		if err != nil {
			return nil, err
		}
		s.info = current.info()
		if opts.ExpectedModel != nil {
			stored := s.info.Pipeline.Model
			switch {
			case !s.info.HasPipeline:
				return nil, fmt.Errorf("%w: raw index has no model pipeline", ErrImmutableConfigMismatch)
			case stored.ID != model.ID:
				return nil, fmt.Errorf("%w: model %q, requested %q", ErrImmutableConfigMismatch, stored.ID, model.ID)
			case stored.Revision != model.Revision:
				return nil, fmt.Errorf("%w: revision %q, requested %q", ErrImmutableConfigMismatch, stored.Revision, model.Revision)
			case stored.Dimensions != model.Dimensions:
				return nil, fmt.Errorf("%w: dimensions %d, requested %d", ErrImmutableConfigMismatch, stored.Dimensions, model.Dimensions)
			case stored.ContextTokens != model.ContextTokens:
				return nil, fmt.Errorf("%w: ContextTokens=%d, requested %d", ErrImmutableConfigMismatch, stored.ContextTokens, model.ContextTokens)
			case stored.DocumentPrefix != model.DocumentPrefix:
				return nil, fmt.Errorf("%w: DocumentPrefix differs", ErrImmutableConfigMismatch)
			case stored.QueryPrefix != model.QueryPrefix:
				return nil, fmt.Errorf("%w: QueryPrefix differs", ErrImmutableConfigMismatch)
			}
		}
		idx, segments, err := d.restoreGeneration(ctx, current, opts.Representation)
		if err != nil {
			return nil, err
		}
		if err := d.syncSegments(ctx, current.manifest); err != nil {
			return nil, err
		}
		if err := d.confirmCurrent(ctx, current); err != nil {
			return nil, err
		}
		idx.state.persistence = s
		s.idx = idx
		s.status = StoreStatus{State: StoreReady, Generation: current.locator()}
		root, _ := os.Stat(d.layout.Root) // No filesystem identity means a cold cache.
		return newSegmentCache(root, current.manifestRef, segments, current.manifest.Segments), nil
	})
	if err != nil {
		return Store{}, err
	}
	s.cache = cache
	return Store{state: s}, nil
}

func (s *storeState) pipeline() *PipelineContract {
	if !s.info.HasPipeline {
		return nil
	}
	return &s.info.Pipeline
}

// Only the bound Index may submit snapshots. Its writer gate serializes saves;
// never hold the status lock over disk I/O or call back into Index here.
func (s *storeState) checkWritable() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.status.State {
	case StoreReady:
		return nil
	case StoreIndeterminate:
		return ErrIndeterminate
	default:
		return ErrStaleGeneration
	}
}

func (s *storeState) saveCandidate(ctx context.Context, base indexRevision, snapshot indexSnapshot) error {
	base.Config.Representation = vector.Float32
	readBase := func(ctx context.Context, d *lockedDirectory, expected Generation, revision indexRevision, pipeline *PipelineContract) (storedGeneration, error) {
		current, err := readSaveBase(ctx, d, expected, revision, pipeline)
		if err != nil {
			return storedGeneration{}, err
		}
		if current.metadata.indexRevision != base {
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

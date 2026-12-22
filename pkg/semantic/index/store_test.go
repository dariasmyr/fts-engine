package index

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func testManifestHash(t *testing.T, root string, id uint64) [32]byte {
	t.Helper()
	data, err := os.ReadFile(storage.NewLayout(root).Manifest(id))
	if err != nil {
		t.Fatal(err)
	}
	return sha256.Sum256(data)
}

func createTestStore(t *testing.T) Store {
	t.Helper()
	s, err := Create(t.Context(), t.TempDir(), newStoreTestIndex(t).Config(), CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func reopenTestStore(t *testing.T, s Store) Store {
	t.Helper()
	next, err := Open(t.Context(), s.state.root, OpenOptions{Representation: s.Index().Config().Representation})
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func storeAdd(t *testing.T, s Store, id document.ID) Generation {
	t.Helper()
	if err := stageTestDocument(t.Context(), s.Index(), id, []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.Index().Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	return s.Status().Generation
}

func TestStoreCacheColdPath(t *testing.T) {
	for _, repr := range []vector.Representation{vector.Float32, vector.Int8} {
		ctx, root := t.Context(), t.TempDir()
		cfg := newStoreTestIndex(t).Config()
		cfg.Representation = repr
		s, err := Create(ctx, root, cfg, CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if other, err := Create(ctx, root, cfg, CreateOptions{}); other != (Store{}) || !errors.Is(err, ErrGenerationExists) {
			t.Fatal(other, err)
		}
		s = reopenTestStore(t, s)
		initial := s.Status()
		if initial.Generation.ID != 1 || initial.State != StoreReady {
			t.Fatal(initial)
		}
		if err := s.Index().Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if result, err := s.Index().Compact(ctx, CompactOptions{}); err != nil || result.Changed || s.Status() != initial {
			t.Fatal(result, err)
		}
		storeAdd(t, s, "one")
		s.state.cache = nil
		storeAdd(t, s, "two")
		s.state.cache = nil
		if result, err := s.Index().Compact(ctx, CompactOptions{}); err != nil || !result.Changed {
			t.Fatal(result, err)
		}
		s = reopenTestStore(t, s)
		if s.Status().Generation.ID != 4 || s.Index().Statistics().LiveVectors != 2 || s.Index().Statistics().Segments != 1 {
			t.Fatal(s.Status())
		}
	}
}

func TestStoreModelContract(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	cfg, err := fixtureConfig(newLineageTestClient(t).Model())
	if err != nil {
		t.Fatal(err)
	}
	model := cfg.Pipeline.Model
	s, err := Create(ctx, root, cfg.Index, CreateOptions{Pipeline: &cfg.Pipeline})
	if err != nil {
		t.Fatal(err)
	}
	cfg.Pipeline.Model.ID = "other"
	if s.Contract().Pipeline.Model != model {
		t.Fatal("retained caller pipeline")
	}
	if _, err := Open(ctx, root, OpenOptions{ExpectedModel: &cfg.Pipeline.Model}); !errors.Is(err, ErrImmutableConfigMismatch) {
		t.Fatal(err)
	}
	opened, err := Open(ctx, root, OpenOptions{ExpectedModel: &model, Representation: vector.Int8})
	if err != nil || opened.Contract() != s.Contract() {
		t.Fatal(err)
	}
}

func TestStoreRejectsStaleAfterOtherStoreCommit(t *testing.T) {
	ctx := t.Context()
	a := createTestStore(t)
	storeAdd(t, a, "one")
	storeAdd(t, a, "two")
	b, c := reopenTestStore(t, a), reopenTestStore(t, a)
	storeAdd(t, a, "three")
	if err := stageTestDocument(ctx, b.Index(), "stale", []float32{1, 0}); err != nil {
		t.Fatal(err)
	}
	if err := b.Index().Commit(ctx); !errors.Is(err, ErrStaleGeneration) || b.Status().State != StoreStale {
		t.Fatal(err)
	}
	if _, err := capture(ctx, b.Index()); !errors.Is(err, ErrPendingMutations) {
		t.Fatal(err)
	}
	if err := b.Index().DeleteDocument(ctx, "one"); !errors.Is(err, ErrStaleGeneration) {
		t.Fatal(err)
	}
	if r, err := c.Index().Compact(ctx, CompactOptions{}); !errors.Is(err, ErrStaleGeneration) || r.Changed || c.Status().State != StoreStale {
		t.Fatal(r, err)
	}
	if reopenTestStore(t, b).Status() != a.Status() {
		t.Fatal("CURRENT changed")
	}
}

func TestStoreRejectsReusedGenerationID(t *testing.T) {
	ctx := t.Context()
	old := createTestStore(t)
	base := storeAdd(t, old, "one")
	a := storeAdd(t, old, "branch-a")
	if err := RestoreGeneration(ctx, old.state.root, RestoreGenerationOptions{Generation: base}); err != nil {
		t.Fatal(err)
	}
	if _, err := Prune(ctx, old.state.root, PruneOptions{RetainGenerations: 2}); err != nil {
		t.Fatal(err)
	}
	next := reopenTestStore(t, old)
	b := storeAdd(t, next, "branch-b")
	if a.ID != b.ID || a == b {
		t.Fatal(a, b)
	}
	if err := RestoreGeneration(ctx, old.state.root, RestoreGenerationOptions{Generation: a}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatal(err)
	}
	if err := stageTestDocument(ctx, old.Index(), "stale", []float32{1, 0}); err != nil {
		t.Fatal(err)
	}
	if err := old.Index().Commit(ctx); !errors.Is(err, ErrStaleGeneration) {
		t.Fatal(err)
	}
	ids, err := reopenTestStore(t, old).Index().DocumentIDs(ctx)
	if err != nil || !slices.Contains(ids, "branch-b") || slices.Contains(ids, "branch-a") {
		t.Fatal(ids, err)
	}
}

func failStep(step checkpoint) func(checkpoint) error {
	return func(got checkpoint) error {
		if got == step {
			return os.ErrPermission
		}
		return nil
	}
}

func TestStoreFirstCommitRetryAfterWriteFailure(t *testing.T) {
	for _, f := range storeWriteFaults() {
		t.Run(f.name, func(t *testing.T) {
			ctx := t.Context()
			s := createTestStore(t)
			before := s.Status()
			view := s.Index().currentView()
			if f.after {
				s.state.cfg.checkpoints.afterStep = failStep(f.step)
			} else {
				s.state.cfg.checkpoints.beforeStep = failStep(f.step)
			}
			if err := stageTestDocument(ctx, s.Index(), "one", []float32{1, 2}); err != nil {
				t.Fatal(err)
			}
			err := s.Index().Commit(ctx)
			if s.Status().Generation != before.Generation || s.state.cache != nil {
				t.Fatal(s.Status())
			}
			disk := reopenTestStore(t, s)
			if f.currentReplaced {
				if !errors.Is(err, ErrIndeterminate) || s.Status().State != StoreIndeterminate || disk.Status().Generation.ID != 2 || disk.Index().Statistics().LiveVectors != 1 || s.Index().Statistics().LiveVectors != 1 {
					t.Fatal(s.Status(), err)
				}
				if err := s.Index().DeleteDocument(ctx, "one"); !errors.Is(err, ErrIndeterminate) {
					t.Fatal(err)
				}
				if _, err := capture(ctx, s.Index()); err != nil {
					t.Fatal(err)
				}
				return
			}
			if !errors.Is(err, os.ErrPermission) || s.Status() != before || disk.Status() != before || s.Index().currentView() != view || disk.Index().Statistics().LiveVectors != 0 {
				t.Fatal(s.Status(), err)
			}
			if _, err := capture(ctx, s.Index()); !errors.Is(err, ErrPendingMutations) {
				t.Fatal(err)
			}
			s.state.cfg.checkpoints = checkpoints{}
			if err := s.Index().Commit(ctx); err != nil || reopenTestStore(t, s).Index().Statistics().LiveVectors != 1 {
				t.Fatal(err)
			}
		})
	}
}

func TestCreateRetrySyncsParent(t *testing.T) {
	ctx, root := t.Context(), filepath.Join(t.TempDir(), "index")
	cfg := newStoreTestIndex(t).Config()
	for range 2 {
		s, err := newStoreState(ctx, root, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		s.cfg.checkpoints.beforeStep = failStep(checkpointSyncParent)
		if got, err := s.create(ctx, cfg, nil); got != (Store{}) || !errors.Is(err, os.ErrPermission) {
			t.Fatal(got, err)
		}
	}
	if _, err := Create(ctx, root, cfg, CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestStoreFactoryFaultsReturnNoHandle(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	s, err := newStoreState(ctx, root, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.checkpoints.afterStep = failStep(checkpointCloseLock)
	if got, err := s.create(ctx, newStoreTestIndex(t).Config(), nil); got != (Store{}) || !errors.Is(err, ErrIndeterminate) {
		t.Fatal(got, err)
	}
	info, err := Inspect(ctx, root, Limits{})
	if err != nil || info.Generation.ID != 1 {
		t.Fatal(info, err)
	}
	next, err := newStoreState(ctx, root, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	next.cfg.checkpoints.afterStep = failStep(checkpointCloseLock)
	if got, err := next.open(ctx, OpenOptions{}); got != (Store{}) || !errors.Is(err, os.ErrPermission) || errors.Is(err, ErrIndeterminate) {
		t.Fatal(got, err)
	}
}

func TestStoreLockedCommitRetryAndIndeterminateCompaction(t *testing.T) {
	ctx := t.Context()
	s := createTestStore(t)
	storeAdd(t, s, "one")
	if err := stageTestDocument(ctx, s.Index(), "two", []float32{2, 1}); err != nil {
		t.Fatal(err)
	}
	lock, err := acquireStoreLock(storage.NewLayout(s.state.root))
	if err != nil {
		t.Fatal(err)
	}
	err = s.Index().Commit(ctx)
	if closeErr := lock.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if !errors.Is(err, ErrLocked) || s.Status().State != StoreReady {
		t.Fatal(err)
	}
	if err := s.Index().Commit(ctx); err != nil {
		t.Fatal(err)
	}
	before := s.Status()
	s.state.cfg.checkpoints.beforeStep = failStep(checkpointSyncRoot)
	r, err := s.Index().Compact(ctx, CompactOptions{})
	if !r.Changed || !errors.Is(err, ErrIndeterminate) || s.Status().State != StoreIndeterminate || s.Status().Generation != before.Generation {
		t.Fatal(r, err, s.Status())
	}
	if s.Index().Statistics().Segments != 1 || reopenTestStore(t, s).Index().Statistics().Segments != 1 {
		t.Fatal("compaction was not applied")
	}
	if err := s.Index().Commit(ctx); !errors.Is(err, ErrIndeterminate) {
		t.Fatal(err)
	}
}

func TestRollbackAndReopen(t *testing.T) {
	s := createTestStore(t)
	ctx := t.Context()
	g := s.Status().Generation
	current := storage.NewLayout(s.state.root).Current
	if err := os.WriteFile(current, []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if other, err := Open(ctx, s.state.root, OpenOptions{}); other != (Store{}) || !errors.Is(err, ErrCorrupt) {
		t.Fatal(other, err)
	}
	if err := os.Remove(current); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, s.state.root, OpenOptions{}); !errors.Is(err, ErrCurrentMissing) {
		t.Fatal(err)
	}
	if _, err := Create(ctx, s.state.root, s.Index().Config(), CreateOptions{}); !errors.Is(err, ErrCurrentMissing) {
		t.Fatal(err)
	}
	if err := RestoreGeneration(ctx, s.state.root, RestoreGenerationOptions{Generation: g}); err != nil {
		t.Fatal(err)
	}
	if reopenTestStore(t, s).Status() != s.Status() {
		t.Fatal("wrong recovery")
	}
	storeAdd(t, s, "same-base")
}

func pruneWithFault(ctx context.Context, s Store, step checkpoint) (PruneResult, error) {
	cfg := s.state.cfg
	cfg.checkpoints = checkpoints{beforeStep: failStep(step)}
	return withLockedDirectory(s.state.root, requireExisting, cfg, func(d *lockedDirectory) (PruneResult, error) { return d.prune(ctx, 1) })
}

func TestPruneAfterIndeterminateRequiresBarrier(t *testing.T) {
	ctx := t.Context()
	s := createTestStore(t)
	s.state.cfg.checkpoints.beforeStep = failStep(checkpointSyncRoot)
	if err := stageTestDocument(ctx, s.Index(), "one", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.Index().Commit(ctx); !errors.Is(err, ErrIndeterminate) {
		t.Fatal(err)
	}
	next, err := newStoreState(ctx, s.state.root, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	next.cfg.checkpoints.beforeStep = failStep(checkpointSyncParent)
	if got, err := next.open(ctx, OpenOptions{}); got != (Store{}) || !errors.Is(err, os.ErrPermission) {
		t.Fatal(got, err)
	}
	for _, step := range []checkpoint{checkpointBarrier, checkpointSyncParent} {
		if r, err := pruneWithFault(ctx, s, step); !errors.Is(err, os.ErrPermission) || r != (PruneResult{}) {
			t.Fatal(r, err)
		}
		if _, err := os.Stat(storage.NewLayout(s.state.root).Manifest(1)); err != nil {
			t.Fatal(err)
		}
	}
	if reopenTestStore(t, s).Status().Generation.ID != 2 {
		t.Fatal("wrong current")
	}
	if r, err := Prune(ctx, s.state.root, PruneOptions{RetainGenerations: 1}); err != nil || r.RemovedGenerations != 1 {
		t.Fatal(r, err)
	}
}

func TestOrphanRetention(t *testing.T) {
	ctx := t.Context()
	s := createTestStore(t)
	s.state.cfg.checkpoints.beforeStep = failStep(checkpointReplaceCurrent)
	if err := stageTestDocument(ctx, s.Index(), "orphan", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := s.Index().Commit(ctx); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
	if storeAdd(t, reopenTestStore(t, s), "three").ID != 3 {
		t.Fatal("missing orphan")
	}
	if _, err := Prune(ctx, s.state.root, PruneOptions{RetainGenerations: 2}); err != nil {
		t.Fatal(err)
	}
	ids, err := storage.NewLayout(s.state.root).GenerationIDs()
	if err != nil || !slices.Equal(ids, []uint64{1, 3}) {
		t.Fatal(ids, err)
	}
}

func TestPrunePreservesObjectsUntilGenerationRemovalIsDurable(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		ctx := t.Context()
		s := createTestStore(t)
		g := storeAdd(t, s, "one")
		l := storage.NewLayout(s.state.root)
		if blocked {
			if err := os.WriteFile(filepath.Join(l.Generation(g.ID), "unknown"), nil, 0600); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Index().DeleteDocument(ctx, "one"); err != nil {
			t.Fatal(err)
		}
		if err := s.Index().Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Index().Compact(ctx, CompactOptions{}); err != nil {
			t.Fatal(err)
		}
		if blocked {
			if _, err := Prune(ctx, s.state.root, PruneOptions{RetainGenerations: 1}); err != nil {
				t.Fatal(err)
			}
			if err := RestoreGeneration(ctx, s.state.root, RestoreGenerationOptions{Generation: g}); err != nil {
				t.Fatal(err)
			}
		} else if _, err := pruneWithFault(ctx, s, checkpointPruneGenerations); !errors.Is(err, os.ErrPermission) {
			t.Fatal(err)
		}
		if entries, err := os.ReadDir(l.Segments); err != nil || len(entries) != 1 {
			t.Fatal(entries, err)
		}
	}
}

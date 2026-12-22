package index

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

type testPersistence struct {
	blocked error
	calls   int
	base    indexRevision
	save    func(indexSnapshot) error
}

func (p *testPersistence) checkWritable() error { return p.blocked }

func (p *testPersistence) saveCandidate(_ context.Context, base indexRevision, next indexSnapshot) error {
	p.calls++
	p.base = base
	if p.save != nil {
		return p.save(next)
	}
	return nil
}

func TestPersistenceBoundOnce(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	store, err := Create(ctx, root, newTestIndex(t).Config(), CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := Open(ctx, root, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []Store{store, loaded} {
		if s.Index().state.persistence != s.state {
			t.Fatal("wrong store binding")
		}
	}
	if newTestIndex(t).HasPersistence() {
		t.Fatal("in-memory index has storage")
	}
}

func TestCommittedBaseAndMetadataOnlyCommit(t *testing.T) {
	ctx := t.Context()
	store := &testPersistence{}
	idx := newTestIndex(t, store)
	mustCommit(t, idx)
	if store.calls != 0 {
		t.Fatal("empty commit saved")
	}
	addTestDocument(t, idx, "a", testChunk("a", "1", 1, 0))
	if err := idx.DeleteDocument(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Compact(ctx, CompactOptions{}); !errors.Is(err, ErrPendingMutations) {
		t.Fatalf("compaction ignored pending revision: %v", err)
	}
	mustCommit(t, idx)
	want := indexRevision{ID: idx.ID(), Config: idx.Config(), NextSegmentID: 1}
	if store.calls != 1 || store.base != want {
		t.Fatalf("metadata-only commit: %d saves, base %+v", store.calls, store.base)
	}
	snapshot, err := capture(ctx, idx)
	if err != nil || snapshot.Revision.IndexVersion != 2 || snapshot.Revision.MaxAllocatedVectorID != 1 {
		t.Fatalf("snapshot: %+v, %v", snapshot.Revision, err)
	}
	restored, err := restore(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	restored.state.persistence = store
	mustCommit(t, restored)
	addTestDocument(t, restored, "b", testChunk("b", "2", 0, 1))
	mustCommit(t, restored)
	if store.calls != 2 || store.base != snapshot.Revision {
		t.Fatalf("restored base: %+v, calls %d", store.base, store.calls)
	}
	result, err := restored.Compact(ctx, CompactOptions{})
	if err != nil || result.Changed || len(result.Selection.SegmentIDs) != 1 || store.calls != 2 {
		t.Fatalf("single live segment: %+v, %v, calls %d", result, err, store.calls)
	}
}

func TestIndeterminateAppliesCandidate(t *testing.T) {
	for _, op := range []string{"commit", "compact"} {
		t.Run(op, func(t *testing.T) {
			store := &testPersistence{}
			idx := compactionTestIndex(t, 2, store)
			old := idx.currentView()
			base, err := capture(t.Context(), idx)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			failure := fmt.Errorf("sync: %w", ErrIndeterminate)
			var next indexRevision
			store.save = func(snapshot indexSnapshot) error {
				next = snapshot.Revision
				store.blocked = failure
				cancel()
				return failure
			}
			if op == "commit" {
				addTestDocument(t, idx, "new", testChunk("new", "n", 1, 0))
				err = idx.Commit(ctx)
			} else {
				var result CompactionResult
				result, err = idx.Compact(ctx, CompactOptions{})
				if !result.Changed || idx.Statistics().Segments != 1 {
					t.Fatalf("compaction not applied: %+v", result)
				}
			}
			if err != failure || idx.currentView() == old || store.base != base.Revision {
				t.Fatalf("incorrect transition: %v, base %+v", err, store.base)
			}
			after, err := capture(t.Context(), idx)
			if err != nil || after.Revision != next {
				t.Fatalf("applied revision: %+v, %v", after.Revision, err)
			}
			if err := idx.Commit(t.Context()); err != failure || store.calls != 3 {
				t.Fatalf("commit on blocked handle: %v, calls %d", err, store.calls)
			}
		})
	}
}

func TestBlockedPersistenceRejectsWrites(t *testing.T) {
	ctx := t.Context()
	store := &testPersistence{}
	idx := compactionTestIndex(t, 1, store)
	before, err := capture(ctx, idx)
	if err != nil {
		t.Fatal(err)
	}
	store.blocked = errors.New("stale")
	for _, write := range []func() error{
		func() error { return idx.AddDocument(ctx, "b", []ChunkEmbedding{testChunk("b", "b", 1, 0)}) },
		func() error {
			return idx.ReplaceDocument(ctx, "doc-00", []ChunkEmbedding{testChunk("doc-00", "x", 1, 0)})
		},
		func() error { return idx.DeleteDocument(ctx, "doc-00") },
		func() error { return idx.Commit(ctx) },
		func() error { _, err := idx.Compact(ctx, CompactOptions{}); return err },
	} {
		if err := write(); err != store.blocked {
			t.Fatalf("write: %v, want stale", err)
		}
	}
	after, err := capture(ctx, idx)
	if err != nil || after.Revision != before.Revision || store.calls != 1 {
		t.Fatalf("blocked write changed state: %+v, %v", after.Revision, err)
	}
	assertNearestDocument(t, idx, []float32{0, 1}, "doc-00")
}

func TestPersistenceReceivesPreparedAdditions(t *testing.T) {
	for _, repr := range []vector.Representation{vector.Float32, vector.Int8} {
		cfg := newTestIndex(t).Config()
		cfg.Representation = repr
		store := &testPersistence{}
		idx, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		idx.state.persistence = store
		addTestDocument(t, idx, "doc", testChunk("doc", "x", 3, 4))
		store.save = func(s indexSnapshot) error {
			count := 0
			for id, v := range s.AddedVectors() {
				count++
				if id != 1 || !reflect.DeepEqual(v, idx.state.pending.additions[0].vector) {
					t.Fatal("expected the original prepared row")
				}
			}
			if count != 1 {
				t.Fatalf("got %d additions", count)
			}
			return nil
		}
		mustCommit(t, idx)
	}
}

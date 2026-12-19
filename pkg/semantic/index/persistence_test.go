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
	base    Revision
	save    func(Snapshot) error
}

func (p *testPersistence) CheckWritable() error { return p.blocked }

func (p *testPersistence) Save(_ context.Context, base Revision, next Snapshot) error {
	p.calls++
	p.base = base
	if p.save != nil {
		return p.save(next)
	}
	return nil
}

func TestPersistenceBoundOnce(t *testing.T) {
	ctx := t.Context()
	snapshot, err := newTestIndex(t).Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var typedNil *testPersistence
	for _, opts := range [][]Option{
		{WithPersistence(nil)},
		{WithPersistence(typedNil)},
		{WithPersistence(&testPersistence{}), WithPersistence(&testPersistence{})},
	} {
		if idx, err := New(snapshot.Revision.Config, opts...); idx != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("New: %v, %v", idx, err)
		}
		if idx, err := Restore(ctx, snapshot, opts...); idx != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("Restore: %v, %v", idx, err)
		}
	}
}

func TestCommittedBaseAndMetadataOnlyCommit(t *testing.T) {
	ctx := t.Context()
	store := &testPersistence{}
	idx := newTestIndex(t, WithPersistence(store))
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
	want := Revision{ID: idx.ID(), Config: idx.Config(), NextSegmentID: 1}
	if store.calls != 1 || store.base != want {
		t.Fatalf("metadata-only commit: %d saves, base %+v", store.calls, store.base)
	}
	snapshot, err := idx.Snapshot(ctx)
	if err != nil || snapshot.Revision.IndexVersion != 2 || snapshot.Revision.MaxAllocatedVectorID != 1 {
		t.Fatalf("snapshot: %+v, %v", snapshot.Revision, err)
	}
	restored, err := Restore(ctx, snapshot, WithPersistence(store))
	if err != nil {
		t.Fatal(err)
	}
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
			idx := compactionTestIndex(t, 2, WithPersistence(store))
			old := idx.View()
			base, err := idx.Snapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			failure := fmt.Errorf("sync: %w", ErrIndeterminate)
			var next Revision
			store.save = func(snapshot Snapshot) error {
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
			if err != failure || idx.View() == old || store.base != base.Revision {
				t.Fatalf("incorrect transition: %v, base %+v", err, store.base)
			}
			after, err := idx.Snapshot(t.Context())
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
	idx := compactionTestIndex(t, 1, WithPersistence(store))
	before, err := idx.Snapshot(ctx)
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
	after, err := idx.Snapshot(ctx)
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
		idx, err := New(cfg, WithPersistence(store))
		if err != nil {
			t.Fatal(err)
		}
		addTestDocument(t, idx, "doc", testChunk("doc", "x", 3, 4))
		store.save = func(s Snapshot) error {
			count := 0
			for id, v := range s.AddedVectors() {
				count++
				if id != 1 || !reflect.DeepEqual(v, idx.pending.additions[0].vector) {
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

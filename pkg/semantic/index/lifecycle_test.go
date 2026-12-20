package index

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"os"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Each successful write allocates one vector, including versions superseded
// before commit. Neither compaction nor opening a store allocates identities.
type lifecycleModel struct {
	rows  map[document.ID]vectorRow
	maxID VectorID
}

func (m lifecycleModel) clone() lifecycleModel {
	return lifecycleModel{rows: maps.Clone(m.rows), maxID: m.maxID}
}

func (m *lifecycleModel) mutate(t *testing.T, idx Index, op string, id document.ID) {
	t.Helper()
	_, exists := m.rows[id]
	chunk := testChunk(id, ChunkID(fmt.Sprint(m.maxID+1)), 1, float32(m.maxID%5))
	var got, want error
	switch op {
	case "add":
		got = idx.AddDocument(t.Context(), id, []ChunkEmbedding{chunk})
		if exists {
			want = ErrDocumentExists
		}
	case "replace":
		got = idx.ReplaceDocument(t.Context(), id, []ChunkEmbedding{chunk})
	case "delete":
		got = idx.DeleteDocument(t.Context(), id)
	default:
		t.Fatalf("unknown operation %q", op)
	}
	if op != "add" && !exists {
		want = ErrDocumentNotFound
	}
	if !errors.Is(got, want) {
		t.Fatalf("%s %q: %v, want %v", op, id, got, want)
	}
	if got != nil {
		return
	}
	if op == "delete" {
		delete(m.rows, id)
		return
	}
	m.maxID++
	m.rows[id] = vectorRow{VectorID: m.maxID, Chunk: chunk.Ref}
}

func (m lifecycleModel) checkView(t *testing.T, view *IndexView) {
	t.Helper()
	ids, err := view.DocumentIDs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(ids)
	if !slices.Equal(ids, slices.Sorted(maps.Keys(m.rows))) {
		t.Fatalf("visible documents %v, want %v", ids, m.rows)
	}
	live := 0
	for _, s := range view.segments {
		for i, row := range s.segment.rows {
			if !s.liveness.Allows(vector.Ordinal(i)) {
				continue
			}
			live++
			if want := m.rows[row.Chunk.DocID]; row != want {
				t.Fatalf("live row %+v, want %+v", row, want)
			}
		}
	}
	if live != len(m.rows) {
		t.Fatalf("live rows %d, want %d", live, len(m.rows))
	}
}

func TestIndexLifecycleAgainstModel(t *testing.T) {
	for _, tc := range []struct {
		name string
		disk bool
		repr vector.Representation
	}{
		{"memory-float32", false, vector.Float32},
		{"memory-int8", false, vector.Int8},
		{"store-float32", true, vector.Float32},
		{"store-int8", true, vector.Int8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			cfg := newTestIndex(t).Config()
			cfg.Representation = tc.repr
			cfg.Operational.Capacity.MaxSegments = 3
			var idx Index
			var store Store
			var err error
			var root string
			if tc.disk {
				root = t.TempDir()
				store, err = Create(ctx, root, cfg, CreateOptions{})
				if err != nil {
					t.Fatal(err)
				}
				idx = store.Index()
			} else {
				idx, err = New(cfg)
				if err != nil {
					t.Fatal(err)
				}
			}
			committed := lifecycleModel{rows: make(map[document.ID]vectorRow)}
			staged := committed.clone()
			check := func() {
				t.Helper()
				committed.checkView(t, idx.View())
				stats, pending := idx.CommittedStatistics()
				dirty := staged.maxID != committed.maxID || !maps.Equal(staged.rows, committed.rows)
				if pending != dirty || stats.MaxAllocatedVectorID != committed.maxID ||
					stats.Documents != len(committed.rows) || stats.LiveVectors != len(committed.rows) ||
					stats.Segments > cfg.Operational.Capacity.MaxSegments {
					t.Fatalf("committed %+v pending=%t, want %+v pending=%t", stats, pending, committed, dirty)
				}
				if s := idx.Statistics(); s.MaxAllocatedVectorID != staged.maxID || s.Documents != len(staged.rows) {
					t.Fatalf("staged %+v, want %+v", s, staged)
				}
			}
			commit := func() {
				t.Helper()
				mustCommit(t, idx)
				committed = staged.clone()
				check()
			}
			mutate := func(op string, id document.ID) {
				t.Helper()
				staged.mutate(t, idx, op, id)
				check()
			}
			commit()
			mutate("add", "a")
			mutate("delete", "a")
			commit()
			for _, id := range []document.ID{"a", "b", "c", "d"} {
				mutate("add", id)
				commit()
			}
			oldView, oldModel := idx.View(), committed.clone()
			var saved Generation
			if tc.disk {
				saved = store.Status().Generation
			}
			rng := rand.New(rand.NewSource(42))
			ops := []string{"add", "replace", "delete"}
			ids := []document.ID{"a", "b", "c", "d"}
			for batch := range 12 {
				t.Logf("batch %d", batch)
				for range 4 {
					mutate(ops[rng.Intn(len(ops))], ids[rng.Intn(len(ids))])
				}
				if batch == 0 {
					mutate("add", "extra")
					cancelled, cancel := context.WithCancel(ctx)
					cancel()
					if err := idx.Commit(cancelled); !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
					check()
					if tc.disk {
						store.state.cfg.checkpoints.beforeStep = failStep(checkpointReplaceCurrent)
						if err := idx.Commit(ctx); !errors.Is(err, os.ErrPermission) {
							t.Fatal(err)
						}
						store.state.cfg.checkpoints = checkpoints{}
						check()
						committed.checkView(t, reopenTestStore(t, store).Index().View())
					}
				}
				commit()
				var opts CompactOptions
				switch batch % 3 {
				case 0:
					opts.SegmentIDs = []SegmentID{idx.View().segments[0].segment.id}
				case 1:
					opts.Policy = &CompactionPolicy{MergeSegmentThreshold: 2, StaleRowThreshold: 1}
				}
				if _, err := idx.Compact(ctx, opts); err != nil {
					t.Fatal(err)
				}
				check()
				if tc.disk && batch%3 == 0 {
					repr := vector.Int8
					if idx.Config().Representation == vector.Int8 {
						repr = vector.Float32
					}
					store, err = Open(ctx, root, OpenOptions{Representation: repr})
					if err != nil {
						t.Fatal(err)
					}
					idx = store.Index()
					check()
				}
			}
			for _, id := range slices.Sorted(maps.Keys(staged.rows)) {
				mutate("delete", id)
			}
			commit()
			if tc.disk {
				if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: saved}); err != nil {
					t.Fatal(err)
				}
				if _, err := Prune(ctx, root, PruneOptions{RetainGenerations: 1}); err != nil {
					t.Fatal(err)
				}
				idx = reopenTestStore(t, store).Index()
				committed, staged = oldModel.clone(), oldModel.clone()
				check()
				mutate("replace", "a")
				commit()
			}
			oldModel.checkView(t, oldView)
		})
	}
}

func TestExhaustedCountersRejectMutationAtomically(t *testing.T) {
	idx := newTestIndex(t)
	addTestDocument(t, idx, "a", testChunk("a", "1", 1, 0))
	mustCommit(t, idx)
	base, err := capture(t.Context(), idx)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		want error
	}{
		{"vector", ErrVectorIDExhausted},
		{"revision", ErrRevisionExhausted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := base
			if tc.want == ErrVectorIDExhausted {
				snap.Revision.MaxAllocatedVectorID = math.MaxUint64
			} else {
				snap.Revision.IndexVersion = math.MaxUint64
			}
			restored, err := restore(t.Context(), snap)
			if err != nil {
				t.Fatal(err)
			}
			before := restored.Statistics()
			err = restored.ReplaceDocument(t.Context(), "a", []ChunkEmbedding{testChunk("a", "2", 0, 1)})
			if !errors.Is(err, tc.want) {
				t.Fatalf("replace: %v, want %v", err, tc.want)
			}
			if stats, pending := restored.CommittedStatistics(); pending || stats != before || restored.Statistics() != before {
				t.Fatalf("state changed: %+v, pending=%t", stats, pending)
			}
		})
	}
}

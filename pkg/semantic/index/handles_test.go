package index_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func TestStoreBindingSurvivesHandleReplacement(t *testing.T) {
	cfg := index.Config{
		Dimensions: 2,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 100, MaxStaleVectors: 100},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 10},
			Search:    index.SearchLimits{MaxResults: 10, MaxCandidateChunks: 100, MaxChunksPerResult: 3},
		},
	}
	for _, source := range []string{"other store", "memory"} {
		t.Run(source, func(t *testing.T) {
			ctx := t.Context()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			rootA, rootB := t.TempDir(), t.TempDir()
			a, err := index.Create(ctx, rootA, cfg, index.CreateOptions{})
			must(err)
			b, err := index.Create(ctx, rootB, cfg, index.CreateOptions{})
			must(err)
			add := func(idx index.Index, id document.ID) {
				t.Helper()
				must(idx.AddDocument(ctx, id, []index.ChunkEmbedding{{
					Ref:       index.Ref{ID: "whole", DocID: id, Field: "body", EndByte: 1},
					Embedding: []float32{1, 0},
				}}))
			}
			add(a.Index(), "A")
			must(a.Index().Commit(ctx))
			add(b.Index(), "B")
			must(b.Index().Commit(ctx))
			storeCopy := a
			original, local := a.Index(), storeCopy.Index()
			replacement := b.Index()
			if source == "memory" {
				replacement, err = index.New(cfg)
				must(err)
			}
			if local != original || storeCopy != a {
				t.Fatal("copies must refer to the same state")
			}
			local, storeCopy = replacement, b
			if local == a.Index() || storeCopy == a || original != a.Index() {
				t.Fatal("reassigning a handle changed the original binding")
			}
			add(original, "X")
			must(a.Index().Commit(ctx))
			for _, tc := range []struct {
				root  string
				store index.Store
				want  []document.ID
			}{
				{rootA, a, []document.ID{"A", "X"}},
				{rootB, b, []document.ID{"B"}},
			} {
				reopened, err := index.Open(ctx, tc.root, index.OpenOptions{})
				must(err)
				if tc.store.Contract() != reopened.Contract() || tc.store.Status() != reopened.Status() {
					t.Fatal("live store and reopened store disagree")
				}
				for _, s := range []index.Store{tc.store, reopened} {
					ids, err := s.Index().DocumentIDs(ctx)
					must(err)
					if !slices.Equal(ids, tc.want) || s.Index().ID() != s.Contract().IndexID {
						t.Fatalf("got %v, want %v with original store identity", ids, tc.want)
					}
				}
			}
		})
	}
}

func TestZeroStoreDoesNotAcceptWrites(t *testing.T) {
	var s index.Store
	idx := s.Index()
	if s.Status().State == index.StoreReady || idx.HasPersistence() || idx.View() != nil {
		t.Fatal("uninitialized store appears ready")
	}
	if err := idx.Commit(t.Context()); !errors.Is(err, index.ErrInvalidConfig) {
		t.Fatalf("zero index Commit: %v", err)
	}
}

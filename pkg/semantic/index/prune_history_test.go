package index

import (
	"errors"
	"math"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
)

func TestPruneAfterRepeatedPartialCompaction(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	idx, first := setupCompactionSave(t, root)
	addTestDocumentSegment(t, ctx, idx, "fourth", []float32{8, 8})
	g, err := writeFixture(ctx, root, idx, fixtureOptions{ExpectedCurrentGeneration: &first})
	if err != nil {
		t.Fatal(err)
	}
	store := openTestRoot(t, root)
	if store.Status().Generation != g {
		t.Fatal("wrong base")
	}
	compact := func(ids ...SegmentID) Generation {
		t.Helper()
		if _, err := store.Index().Compact(ctx, CompactOptions{SegmentIDs: ids}); err != nil {
			t.Fatal(err)
		}
		return store.Status().Generation
	}
	middle := compact(1, 2)
	last := compact(3, 4)
	prune := func(keep int, want PruneResult) {
		t.Helper()
		got, err := Prune(ctx, root, PruneOptions{RetainGenerations: keep})
		if err != nil || got != want {
			t.Fatalf("Prune(%d) = %+v, %v; want %+v", keep, got, err, want)
		}
	}
	// [A,B,C] -> [A,B,C,D] -> [E,C,D] -> [E,F]. E is shared.
	prune(2, PruneResult{RemovedGenerations: 2, RemovedSegmentObjects: 2})
	for _, gen := range []Generation{middle, last} {
		if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: gen}); err != nil {
			t.Fatal(err)
		}
		loaded, err := readFixture(ctx, root, fixtureReadOptions{})
		if err != nil || loaded.Index.Statistics().LiveVectors != 4 {
			t.Fatalf("restore %v: %v", gen, err)
		}
	}
	prune(1, PruneResult{RemovedGenerations: 1, RemovedSegmentObjects: 2})
	entries, err := os.ReadDir(storage.NewLayout(root).Segments)
	if err != nil || len(entries) != 2 {
		t.Fatalf("remaining objects: %v, %v", entries, err)
	}
}

func TestGenerationLoadBudgetBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name                                       string
		manifest, metadata, vectors, graph, budget uint64
		dimensions                                 int
		want                                       error
	}{
		{"exact", 1, 2, 3, 4, 85, 1, nil}, {"one byte over", 1, 2, 3, 4, 84, 1, ErrLimitExceeded},
		{"metadata multiply overflow", 0, math.MaxUint64/16 + 1, 0, 0, math.MaxUint64, 0, ErrLimitExceeded},
		{"vector multiply overflow", 0, 0, math.MaxUint64/4 + 1, 0, math.MaxUint64, 0, ErrLimitExceeded},
		{"graph multiply overflow", 0, 0, 0, math.MaxUint64/8 + 1, math.MaxUint64, 0, ErrLimitExceeded},
		{"sum overflow", math.MaxUint64, 0, 1, 0, math.MaxUint64, 0, ErrLimitExceeded},
		{"scratch addition overflow", math.MaxUint64 - 7, 0, 0, 0, math.MaxUint64, 1, ErrLimitExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := DefaultLimits()
			l.MaxFileBytes = math.MaxUint64
			l.MaxLoadBytes = tc.budget
			m := manifestcodec.Manifest{MetadataRef: binio.FileRef{Size: tc.metadata}, Segments: []manifestcodec.SegmentRef{{VectorsFile: binio.FileRef{Size: tc.vectors}, GraphFile: binio.FileRef{Size: tc.graph}}}}
			if err := validateGenerationLoadBudget(tc.manifest, m, tc.dimensions, l); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

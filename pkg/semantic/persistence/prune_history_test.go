package persistence

import (
	"errors"
	"math"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/generationcodec"
)

func TestPruneAfterRepeatedPartialCompaction(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	idx, first := setupCompactionSave(t, root)
	addTestDocumentSegment(t, ctx, idx, "fourth", []float32{8, 8})
	g, err := Save(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &first})
	if err != nil {
		t.Fatal(err)
	}
	compact := func(ids ...index.SegmentID) Generation {
		t.Helper()
		next, err := CompactAndSave(ctx, root, idx, CompactAndSaveOptions{SaveOptions: SaveOptions{ExpectedCurrentGeneration: &g}, SegmentIDs: ids})
		if err != nil {
			t.Fatal(err)
		}
		g = next
		return g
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
		if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: gen}); err != nil {
			t.Fatal(err)
		}
		loaded, err := Load(ctx, root, LoadOptions{})
		if err != nil || loaded.Index.Statistics().LiveVectors != 4 {
			t.Fatalf("restore %v: %v", gen, err)
		}
	}
	prune(1, PruneResult{RemovedGenerations: 1, RemovedSegmentObjects: 2})
	entries, err := os.ReadDir(newLayout(root).segments)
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
			m := generationcodec.Manifest{MetadataRef: generationcodec.FileRef{Size: tc.metadata}, Segments: []generationcodec.SegmentRef{{VectorsFile: generationcodec.FileRef{Size: tc.vectors}, GraphFile: generationcodec.FileRef{Size: tc.graph}}}}
			if err := validateGenerationLoadBudget(tc.manifest, m, tc.dimensions, l); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

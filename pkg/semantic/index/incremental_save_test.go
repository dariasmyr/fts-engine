package index

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
)

func TestIncrementalSaveWritesOnlyNewSegmentFiles(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	idx := newStoreTestIndex(t)
	for i, doc := range []document.ID{"deleted", "kept"} {
		if err := stageTestDocument(ctx, idx, doc, []float32{float32(i + 1), 2}); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	current, err := writeFixture(ctx, root, idx, fixtureOptions{ExpectedCurrentGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := readFixture(ctx, root, fixtureReadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	idx = loaded.Index
	layout := storage.NewLayout(root)
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	var writes, graphWrites, reuses int
	cfg.checkpoints = newCheckpoints(func(step checkpoint) error {
		switch step {
		case checkpointWriteVectors:
			writes++
		case checkpointWriteGraph:
			graphWrites++
		case checkpointVerifyReusedSegment:
			reuses++
			entries, err := os.ReadDir(layout.Segments)
			if err != nil {
				return err
			}
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), ".tmp-seg-") {
					t.Fatalf("reuse created temporary segment %q", entry.Name())
				}
			}
		}
		return nil
	}, nil)
	readCurrent := func() storedGeneration {
		t.Helper()
		result, err := withLockedDirectory(root, requireExisting, cfg, func(op *lockedDirectory) (storedGeneration, error) {
			return readCurrentGeneration(ctx, op.layout, op.limits)
		})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	first := readCurrent()
	if len(first.manifest.Segments) != 1 {
		t.Fatalf("initial segment count = %d, want 1", len(first.manifest.Segments))
	}
	current, err = saveSnapshot(ctx, root, testSnapshot(t, ctx, idx), nil, current, cfg)
	if err != nil || writes != 0 || graphWrites != 0 || reuses != 1 {
		t.Fatalf("unchanged save: %v, vector writes=%d, graph writes=%d, reuses=%d", err, writes, graphWrites, reuses)
	}
	unchanged := readCurrent()
	if len(unchanged.manifest.Segments) != 1 || unchanged.manifest.Segments[0] != first.manifest.Segments[0] ||
		unchanged.manifest.MetadataRef != first.manifest.MetadataRef {
		t.Fatal("unchanged save changed content refs")
	}

	store := openTestRoot(t, root)
	idx = store.Index()
	store.state.cfg.checkpoints = cfg.checkpoints
	if err := idx.DeleteDocument(ctx, "deleted"); err != nil {
		t.Fatal(err)
	}
	err = idx.Commit(ctx)
	current = store.Status().Generation
	if err != nil || writes != 0 || graphWrites != 0 || reuses != 2 {
		t.Fatalf("liveness-only save: %v, vector writes=%d, graph writes=%d, reuses=%d", err, writes, graphWrites, reuses)
	}
	deleted := readCurrent()
	if len(deleted.manifest.Segments) != 1 || deleted.manifest.Segments[0] != first.manifest.Segments[0] ||
		deleted.manifest.MetadataRef == first.manifest.MetadataRef {
		t.Fatal("liveness-only save must keep the physical ref and replace metadata")
	}

	if err := stageTestDocument(ctx, idx, "new", []float32{7, 8}); err != nil {
		t.Fatal(err)
	}
	err = idx.Commit(ctx)
	current = store.Status().Generation
	if err != nil || writes != 1 || graphWrites != 1 || reuses != 3 {
		t.Fatalf("save with one new segment: %v, vector writes=%d, graph writes=%d, reuses=%d", err, writes, graphWrites, reuses)
	}
	result := readCurrent()
	if len(result.manifest.Segments) != 2 || result.manifest.Segments[0] != first.manifest.Segments[0] {
		t.Fatalf("unexpected segment refs: %+v", result.manifest.Segments)
	}
	loaded, err = readFixture(ctx, root, fixtureReadOptions{})
	if err != nil || loaded.Generation != current {
		t.Fatalf("load saved generation: %+v, %v", loaded.Generation, err)
	}
	hits, err := loaded.Index.Search(ctx, [][]float32{{2, 2}}, 2, QueryConfig{})
	if err != nil || len(hits.Hits) != 2 || hits.Hits[0].BestChunk.DocID != "kept" || hits.Hits[1].BestChunk.DocID != "new" {
		t.Fatalf("unexpected search after save: %+v, %v", hits, err)
	}
}

func TestIncrementalSaveRejectsReuseFailureBeforePublication(t *testing.T) {
	t.Parallel()
	injected := errors.New("injected reuse failure")
	for _, tt := range []struct {
		name          string
		missingObject bool
		want          error
	}{
		{name: "missing object", missingObject: true, want: ErrCorrupt},
		{name: "verification checkpoint", want: injected},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, root := t.Context(), t.TempDir()
			idx := newStoreTestIndex(t)
			addTestSegment(t, ctx, idx)
			current := saveTestGenerations(t, ctx, root, idx, 1)[0]
			layout := storage.NewLayout(root)
			cfg, err := newSettings(Limits{})
			if err != nil {
				t.Fatal(err)
			}
			before, err := readTestCurrent(ctx, root, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if tt.missingObject {
				entries, err := os.ReadDir(layout.Segments)
				if err != nil || len(entries) != 1 {
					t.Fatalf("segment entries: %v, %v", entries, err)
				}
				if err := os.Rename(layout.Segment(entries[0].Name()), layout.Segment("moved-away")); err != nil {
					t.Fatal(err)
				}
			}
			cfg.checkpoints = newCheckpoints(func(step checkpoint) error {
				if step == checkpointWriteVectors {
					t.Fatal("reuse error fell back to writing")
				}
				if !tt.missingObject && step == checkpointVerifyReusedSegment {
					return injected
				}
				return nil
			}, nil)
			if next, err := saveSnapshot(ctx, root, testSnapshot(t, ctx, idx), nil, current, cfg); !errors.Is(err, tt.want) || next != (Generation{}) {
				t.Fatalf("save = %+v, %v; want %v", next, err, tt.want)
			}
			after, err := readTestCurrent(ctx, root, cfg)
			if err != nil || after != before {
				t.Fatalf("failed reuse changed CURRENT: %+v, %v", after, err)
			}
			if _, err := os.Lstat(layout.Generation(current.ID + 1)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed reuse left a new generation: %v", err)
			}
		})
	}
}

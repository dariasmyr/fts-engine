package semanticpersist

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
)

func TestIncrementalSaveWritesOnlyNewSegmentFiles(t *testing.T) {
	t.Parallel()
	ctx, root := t.Context(), t.TempDir()
	idx := newTestIndex(t)
	for i, doc := range []fts.DocID{"deleted", "kept"} {
		if err := stageTestDocument(ctx, idx, doc, []float32{float32(i + 1), 2}); err != nil {
			t.Fatal(err)
		}
	}
	current, err := CommitAndSave(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(ctx, root, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	idx = loaded.Index
	layout := storage.NewLayout(root)
	cfg, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	var writes, graphWrites, reuses int
	cfg.Checkpoints = storage.NewCheckpoints(func(step storage.Checkpoint) error {
		switch step {
		case storage.CheckpointWriteVectors:
			writes++
		case storage.CheckpointWriteGraph:
			graphWrites++
		case storage.CheckpointVerifyReusedSegment:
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
	readCurrent := func() storage.Descriptor {
		t.Helper()
		result, err := storage.WithOperationResult(root, storage.Existing, cfg, func(op *storage.Operation) (storage.Descriptor, error) {
			return op.ReadCurrentGeneration(ctx)
		})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	first := readCurrent()
	if len(first.Manifest.Segments) != 1 {
		t.Fatalf("initial segment count = %d, want 1", len(first.Manifest.Segments))
	}
	current, err = saveCommitted(ctx, root, idx.CommittedData, nil, current, cfg)
	if err != nil || writes != 0 || graphWrites != 0 || reuses != 1 {
		t.Fatalf("unchanged save: %v, vector writes=%d, graph writes=%d, reuses=%d", err, writes, graphWrites, reuses)
	}
	unchanged := readCurrent()
	if len(unchanged.Manifest.Segments) != 1 || unchanged.Manifest.Segments[0] != first.Manifest.Segments[0] ||
		unchanged.Manifest.MetadataRef != first.Manifest.MetadataRef {
		t.Fatal("unchanged save changed content refs")
	}

	if err := idx.DeleteDocument(ctx, "deleted"); err != nil {
		t.Fatal(err)
	}
	current, err = commitAndSave(ctx, root, idx.Commit, nil, current, cfg)
	if err != nil || writes != 0 || graphWrites != 0 || reuses != 2 {
		t.Fatalf("liveness-only save: %v, vector writes=%d, graph writes=%d, reuses=%d", err, writes, graphWrites, reuses)
	}
	deleted := readCurrent()
	if len(deleted.Manifest.Segments) != 1 || deleted.Manifest.Segments[0] != first.Manifest.Segments[0] ||
		deleted.Manifest.MetadataRef == first.Manifest.MetadataRef {
		t.Fatal("liveness-only save must keep the physical ref and replace metadata")
	}

	if err := stageTestDocument(ctx, idx, "new", []float32{7, 8}); err != nil {
		t.Fatal(err)
	}
	current, err = commitAndSave(ctx, root, idx.Commit, nil, current, cfg)
	if err != nil || writes != 1 || graphWrites != 1 || reuses != 3 {
		t.Fatalf("save with one new segment: %v, vector writes=%d, graph writes=%d, reuses=%d", err, writes, graphWrites, reuses)
	}
	result := readCurrent()
	if len(result.Manifest.Segments) != 2 || result.Manifest.Segments[0] != first.Manifest.Segments[0] {
		t.Fatalf("unexpected segment refs: %+v", result.Manifest.Segments)
	}
	loaded, err = Load(ctx, root, LoadOptions{})
	if err != nil || loaded.Generation != current {
		t.Fatalf("load saved generation: %+v, %v", loaded.Generation, err)
	}
	hits, err := loaded.Index.Search(ctx, [][]float32{{1, 2}}, 2, index.QueryConfig{})
	if err != nil || len(hits.Hits) != 2 || hits.Hits[0].DocID != "kept" || hits.Hits[1].DocID != "new" {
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
			idx := newTestIndex(t)
			addTestSegment(t, ctx, idx)
			current := saveTestGenerations(t, ctx, root, idx, 1)[0]
			layout := storage.NewLayout(root)
			cfg, err := storage.NewSettings(storage.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			before, err := readTestCurrentHead(ctx, root, cfg)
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
			cfg.Checkpoints = storage.NewCheckpoints(func(step storage.Checkpoint) error {
				if step == storage.CheckpointWriteVectors {
					t.Fatal("reuse error fell back to writing")
				}
				if !tt.missingObject && step == storage.CheckpointVerifyReusedSegment {
					return injected
				}
				return nil
			}, nil)
			if next, err := saveCommitted(ctx, root, idx.CommittedData, nil, current, cfg); !errors.Is(err, tt.want) || next != (Generation{}) {
				t.Fatalf("save = %+v, %v; want %v", next, err, tt.want)
			}
			after, err := readTestCurrentHead(ctx, root, cfg)
			if err != nil || after != before {
				t.Fatalf("failed reuse changed CURRENT: %+v, %v", after, err)
			}
			if _, err := os.Lstat(layout.Generation(current.ID + 1)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed reuse left a new generation: %v", err)
			}
		})
	}
}

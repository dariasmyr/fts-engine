package semanticpersist

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

func TestValidatePersistedStateMetadata(t *testing.T) {
	t.Parallel()

	config := newTestIndex(t).Config()
	valid := generationformat.IndexState{
		ID:                   semantic.IndexID{1},
		Config:               config,
		MaxAllocatedVectorID: 3,
		NextSegmentID:        3,
		Segments: []generationformat.SegmentState{
			{
				ID: 1,
				Rows: []semantic.VectorRow{
					metadataTestRow(1, "doc-a", "a-1"),
					metadataTestRow(2, "doc-a", "a-2"),
				},
				LivenessWords: []uint64{0b11},
			},
			{
				ID:            2,
				Rows:          []semantic.VectorRow{metadataTestRow(3, "doc-b", "b-1")},
				LivenessWords: []uint64{0b1},
			},
		},
	}

	tests := []struct {
		name    string
		mutate  func(*generationformat.IndexState)
		wantErr error
	}{
		{
			name: "zero vector ID",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[0].Rows[0].VectorID = 0
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "unordered vector IDs within segment",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[0].Rows[1].VectorID = 1
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "duplicate segment ID",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[1].ID = state.Segments[0].ID
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "global vector order",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[1].Rows[0].VectorID = 2
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "allocated watermark",
			mutate: func(state *generationformat.IndexState) {
				state.MaxAllocatedVectorID = 2
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "next segment watermark",
			mutate: func(state *generationformat.IndexState) {
				state.NextSegmentID = 2
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "configured segment count",
			mutate: func(state *generationformat.IndexState) {
				state.Config.Operational.Capacity.MaxSegments = 1
			},
			wantErr: ErrLimitExceeded,
		},
		{
			name: "live vector count",
			mutate: func(state *generationformat.IndexState) {
				setValidationRows(state, 17, true)
			},
			wantErr: ErrLimitExceeded,
		},
		{
			name: "stale vector count",
			mutate: func(state *generationformat.IndexState) {
				setValidationRows(state, 17, false)
			},
			wantErr: ErrLimitExceeded,
		},
		{
			name: "duplicate physical chunk",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[0].Rows[1].Chunk = state.Segments[0].Rows[0].Chunk
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "live document spans segments",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[1].Rows[0].Chunk.DocID = "doc-a"
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "non-contiguous live document vector IDs",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[0].Rows[1].VectorID = 3
				state.Segments[1].Rows[0].VectorID = 4
				state.MaxAllocatedVectorID = 4
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "chunks per live document",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[0].Rows = append(state.Segments[0].Rows, metadataTestRow(3, "doc-a", "a-3"))
				state.Segments[0].LivenessWords[0] = 0b111
				state.Segments[1].Rows[0].VectorID = 4
				state.MaxAllocatedVectorID = 4
			},
			wantErr: ErrLimitExceeded,
		},
		{
			name: "invalid metadata range",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[0].Rows[0].Chunk.StartByte = 2
			},
			wantErr: ErrCorrupt,
		},
		{
			name: "invalid UTF-8 document ID",
			mutate: func(state *generationformat.IndexState) {
				state.Segments[0].Rows[0].Chunk.DocID = fts.DocID("\xff")
			},
			wantErr: ErrCorrupt,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := cloneGenerationState(valid)
			test.mutate(&state)
			if err := validatePersistedStateMetadata(context.Background(), state); !errors.Is(err, test.wantErr) {
				t.Fatalf("validatePersistedStateMetadata() error = %v, want %v", err, test.wantErr)
			}
		})
	}

	if err := validatePersistedStateMetadata(context.Background(), valid); err != nil {
		t.Fatalf("valid metadata error = %v", err)
	}
	empty := generationformat.IndexState{ID: semantic.IndexID{1}, Config: config, NextSegmentID: 1}
	if err := validatePersistedStateMetadata(context.Background(), empty); err != nil {
		t.Fatalf("empty metadata error = %v", err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := validatePersistedStateMetadata(canceled, valid); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled validation error = %v, want context.Canceled", err)
	}
}

func metadataTestRow(vectorID semantic.VectorID, documentID fts.DocID, chunkID semantic.ChunkID) semantic.VectorRow {
	return semantic.VectorRow{
		VectorID: vectorID,
		Chunk: semantic.Ref{
			ID: chunkID, DocID: documentID, Field: fts.DefaultField, EndByte: 1,
		},
	}
}

func cloneGenerationState(state generationformat.IndexState) generationformat.IndexState {
	state.Segments = append([]generationformat.SegmentState(nil), state.Segments...)
	for i := range state.Segments {
		state.Segments[i].Rows = append([]semantic.VectorRow(nil), state.Segments[i].Rows...)
		state.Segments[i].LivenessWords = append([]uint64(nil), state.Segments[i].LivenessWords...)
	}
	return state
}

func setValidationRows(state *generationformat.IndexState, count int, live bool) {
	rows := make([]semantic.VectorRow, count)
	for i := range rows {
		rows[i] = metadataTestRow(
			semantic.VectorID(i+1),
			fts.DocID("doc-"+string(rune('a'+i))),
			semantic.ChunkID("chunk-"+string(rune('a'+i))),
		)
	}
	word := uint64(0)
	if live {
		word = uint64(1)<<uint(count) - 1
	}
	state.Segments = []generationformat.SegmentState{{ID: 1, Rows: rows, LivenessWords: []uint64{word}}}
	state.MaxAllocatedVectorID = semantic.VectorID(count)
	state.NextSegmentID = 2
}

func TestMetadataOnlyOperationsRejectSemanticallyCorruptCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	index := newTestIndex(t)
	addTestSegment(t, ctx, index)
	generations := saveTestGenerations(t, ctx, root, index, 2)
	rewriteGenerationState(t, root, generations[1], true, func(state *generationformat.IndexState) {
		state.Segments[0].Rows[0].VectorID = 0
	})

	if _, err := Inspect(ctx, root, LoadOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Inspect() error = %v, want ErrCorrupt", err)
	}
	if _, _, err := Load(ctx, root, LoadOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Load() error = %v, want ErrCorrupt", err)
	}
	if _, err := pruneForTest(ctx, root, 1, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Prune() error = %v, want ErrCorrupt", err)
	}
	if _, err := Save(ctx, root, index, SaveOptions{ExpectedGeneration: &generations[1]}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Save() error = %v, want ErrCorrupt", err)
	}
	if err := validateDirectory(newLayout(root).generation(generations[0].ID)); err != nil {
		t.Fatalf("predecessor changed after rejected operations: %v", err)
	}
	if _, err := os.Lstat(newLayout(root).generation(generations[1].ID + 1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected successor generation error = %v, want os.ErrNotExist", err)
	}
}

func TestLoadServiceRejectsSemanticallyCorruptCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	client := newLineageTestClient(t)
	config, err := service.DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	semanticService, err := service.New(client, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := semanticService.AddDocument(ctx, persistenceDocument("corrupt")); err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	generation, err := SaveService(ctx, root, semanticService, SaveOptions{ExpectedGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	rewriteGenerationState(t, root, generation, true, func(state *generationformat.IndexState) {
		state.Segments[0].Rows[0].VectorID = 0
	})

	if _, _, err := LoadService(ctx, root, client, LoadOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("LoadService() error = %v, want ErrCorrupt", err)
	}
}

func TestPruneDoesNotRetainSemanticallyCorruptHistory(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	index := newTestIndex(t)
	addTestSegment(t, ctx, index)
	generations := saveTestGenerations(t, ctx, root, index, 3)
	rewriteGenerationState(t, root, generations[1], false, func(state *generationformat.IndexState) {
		state.NextSegmentID = state.Segments[0].ID
	})

	result, err := pruneForTest(ctx, root, 2, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedGenerations != 1 {
		t.Fatalf("removed generations = %d, want 1", result.RemovedGenerations)
	}
	if _, err := os.Lstat(newLayout(root).generation(generations[1].ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid historical generation error = %v, want os.ErrNotExist", err)
	}
	for _, generation := range []Generation{generations[0], generations[2]} {
		if err := validateDirectory(newLayout(root).generation(generation.ID)); err != nil {
			t.Fatalf("retained generation %d: %v", generation.ID, err)
		}
	}
}

func TestRecoverRejectsSemanticallyCorruptCandidateWithoutChangingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	index := newTestIndex(t)
	addTestSegment(t, ctx, index)
	generations := saveTestGenerations(t, ctx, root, index, 2)
	rewriteGenerationState(t, root, generations[0], false, func(state *generationformat.IndexState) {
		state.MaxAllocatedVectorID = 0
	})

	if err := RecoverGeneration(ctx, root, RecoverOptions{Generation: generations[0]}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("RecoverGeneration() error = %v, want ErrCorrupt", err)
	}
	info, err := Inspect(ctx, root, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if info.Generation != generations[1] {
		t.Fatalf("current generation = %+v, want %+v", info.Generation, generations[1])
	}
}

func rewriteGenerationState(
	t *testing.T,
	root string,
	generation Generation,
	updateCurrent bool,
	mutate func(*generationformat.IndexState),
) {
	t.Helper()

	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	config := generationFormatConfig(settings.limits)
	l := newLayout(root)
	stateData, err := os.ReadFile(l.state(generation.ID))
	if err != nil {
		t.Fatal(err)
	}
	state, err := generationformat.DecodeState(stateData, config)
	if err != nil {
		t.Fatal(err)
	}
	mutate(&state)
	stateData, stateRef, err := generationformat.EncodeState(state, config)
	if err != nil {
		t.Fatalf("encode structurally valid mutated state: %v", err)
	}
	if err := os.WriteFile(l.state(generation.ID), stateData, 0o600); err != nil {
		t.Fatal(err)
	}

	manifestData, err := os.ReadFile(l.manifest(generation.ID))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := generationformat.DecodeManifest(manifestData, config)
	if err != nil {
		t.Fatal(err)
	}
	manifest.State = stateRef
	manifestData, _, err = generationformat.EncodeManifest(manifest, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(l.manifest(generation.ID), manifestData, 0o600); err != nil {
		t.Fatal(err)
	}
	if !updateCurrent {
		return
	}
	headData, err := generationformat.EncodeHead(generationformat.Head{
		GenerationID: generation.ID,
		ManifestHash: sha256.Sum256(manifestData),
	}, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(l.current, headData, 0o600); err != nil {
		t.Fatal(err)
	}
}

package semanticpersist

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/ssta"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

func metadataTestRow(vectorID index.VectorID, documentID fts.DocID, chunkID index.ChunkID) index.VectorRow {
	return index.VectorRow{
		VectorID: vectorID,
		Chunk: index.Ref{
			ID: chunkID, DocID: documentID, Field: fts.DefaultField, EndByte: 1,
		},
	}
}

func TestMetadataOnlyOperationsRejectSemanticallyCorruptCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	generations := saveTestGenerations(t, ctx, root, idx, 2)
	rewriteGenerationState(t, root, generations[1], true, func(metadata *ssta.IndexState) {
		metadata.Segments[0].Rows[0].VectorID = 0
	})

	if _, err := ReadCurrentMetadata(ctx, root, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadCurrentMetadata() error = %v, want ErrCorrupt", err)
	}
	if _, err := Load(ctx, root, LoadOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Load() error = %v, want ErrCorrupt", err)
	}
	if _, err := pruneForTest(ctx, root, 1, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Prune() error = %v, want ErrCorrupt", err)
	}
	if _, err := Save(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &generations[1]}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Save() error = %v, want ErrCorrupt", err)
	}
	if err := persistfs.ValidateDirectory(storagefiles.NewLayout(root).Generation(generations[0].ID)); err != nil {
		t.Fatalf("predecessor changed after rejected operations: %v", err)
	}
	if _, err := os.Lstat(storagefiles.NewLayout(root).Generation(generations[1].ID + 1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected successor generation error = %v, want os.ErrNotExist", err)
	}
}

func TestMetadataOnlyOperationsRejectMatrixSizeMismatch(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	generations := saveTestGenerations(t, ctx, root, idx, 2)
	l := storagefiles.NewLayout(root)
	// Preserve the actual object and its manifest refs; only the independently
	// valid SSTA row count changes. The fixture recomputes SSTA, manifest and head integrity.
	rewriteGenerationState(t, root, generations[1], true, func(metadata *ssta.IndexState) {
		segment := &metadata.Segments[0]
		metadata.MaxAllocatedVectorID++
		segment.Rows = append(segment.Rows, metadataTestRow(metadata.MaxAllocatedVectorID, "other", "other"))
	})
	if _, err := Load(ctx, root, LoadOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Load() = %v, want ErrCorrupt", err)
	}
	if _, err := ReadCurrentMetadata(ctx, root, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("ReadCurrentMetadata() = %v, want ErrCorrupt", err)
	}
	if _, err := pruneForTest(ctx, root, 1, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Prune() = %v, want ErrCorrupt", err)
	}
	if err := persistfs.ValidateDirectory(l.Generation(generations[0].ID)); err != nil {
		t.Fatalf("predecessor changed: %v", err)
	}
}

func TestPruneDistinguishesHistoricalCorruptionFromBudget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limits Limits
		want   error
	}{
		{name: "own capacity"},
		{name: "external budget", limits: Limits{MaxDocuments: 1}, want: ErrLimitExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			idx := newTestIndex(t)
			if err := idx.AddDocument(ctx, "doc", []index.ChunkEmbedding{
				{Ref: metadataTestRow(1, "doc", "one").Chunk, Embedding: []float32{1, 2}},
				{Ref: metadataTestRow(2, "doc", "two").Chunk, Embedding: []float32{2, 3}},
			}); err != nil {
				t.Fatal(err)
			}
			if err := idx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			gens := saveTestGenerations(t, ctx, root, idx, 3)
			rewriteGenerationState(t, root, gens[1], false, func(metadata *ssta.IndexState) {
				if tc.want == nil {
					metadata.Config.Operational.Ingestion.MaxChunksPerDocument = 1
					metadata.Config.Operational.Search.MaxChunksPerResult = 1
					if err := metadata.Config.ValidateCanonical(); err != nil {
						t.Fatal(err)
					}
				} else {
					metadata.Segments[0].Rows[1].Chunk.DocID = "other"
				}
			})
			if _, err := pruneForTest(ctx, root, 2, tc.limits); !errors.Is(err, tc.want) {
				t.Errorf("Prune() = %v, want %v", err, tc.want)
			}
			for _, n := range []int{0, 2} {
				if err := persistfs.ValidateDirectory(storagefiles.NewLayout(root).Generation(gens[n].ID)); err != nil {
					t.Fatal(err)
				}
			}
			_, err := os.Lstat(storagefiles.NewLayout(root).Generation(gens[1].ID))
			if tc.want == nil && !errors.Is(err, os.ErrNotExist) || tc.want != nil && err != nil {
				t.Fatalf("historical generation: %v", err)
			}
		})
	}
}

func TestLoadChecksModelBeforeDomainRowValidation(t *testing.T) {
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
	generation, err := SaveService(ctx, root, semanticService, SaveOptions{ExpectedCurrentGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	rewriteGenerationState(t, root, generation, true, func(metadata *ssta.IndexState) {
		metadata.Segments[0].Rows[0].VectorID = 0
	})

	model := client.Model()
	model.Revision += "-different"
	mismatch, err := embedding.NewClient(model, client.Embed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Load(ctx, root, LoadOptions{Client: client}); !errors.Is(err, ErrCorrupt) || !errors.Is(err, index.ErrInvalidSegment) {
		t.Fatalf("Load with matching model = %v, want domain row corruption", err)
	}
	if _, err := Load(ctx, root, LoadOptions{Client: mismatch}); !errors.Is(err, service.ErrModelServiceUnavailable) {
		t.Fatalf("Load with mismatched model = %v, want model error before row validation", err)
	}

	rewriteGenerationState(t, root, generation, true, func(metadata *ssta.IndexState) {
		row := &metadata.Segments[0].Rows[0]
		row.VectorID = 1
		row.Chunk.Field = "" // Encodable on the wire, invalid in the domain.
	})
	if _, err := Load(ctx, root, LoadOptions{Client: mismatch}); !errors.Is(err, service.ErrModelServiceUnavailable) {
		t.Fatalf("Load with invalid reference and mismatched model = %v, want model error", err)
	}
	if _, err := Load(ctx, root, LoadOptions{Client: client}); !errors.Is(err, ErrCorrupt) || !errors.Is(err, index.ErrInvalidSegment) {
		t.Fatalf("Load with invalid reference and matching model = %v, want domain corruption", err)
	}
	if _, err := ReadCurrentMetadata(ctx, root, Limits{}); !errors.Is(err, ErrCorrupt) || !errors.Is(err, index.ErrInvalidSegment) {
		t.Fatalf("ReadCurrentMetadata with invalid reference = %v, want domain corruption", err)
	}

	rewriteGenerationState(t, root, generation, true, func(metadata *ssta.IndexState) {
		metadata.ID = index.IndexID{}
	})
	if _, err := Load(ctx, root, LoadOptions{Client: mismatch}); !errors.Is(err, ErrCorrupt) || !errors.Is(err, index.ErrInternalState) {
		t.Fatalf("Load with invalid header = %v, want header corruption before model check", err)
	}
}

func TestPruneDoesNotRetainSemanticallyCorruptHistory(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	generations := saveTestGenerations(t, ctx, root, idx, 3)
	rewriteGenerationState(t, root, generations[1], false, func(metadata *ssta.IndexState) {
		metadata.NextSegmentID = metadata.Segments[0].ID
	})

	result, err := pruneForTest(ctx, root, 2, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedGenerations != 1 {
		t.Fatalf("removed generations = %d, want 1", result.RemovedGenerations)
	}
	if _, err := os.Lstat(storagefiles.NewLayout(root).Generation(generations[1].ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid historical generation error = %v, want os.ErrNotExist", err)
	}
	for _, generation := range []Generation{generations[0], generations[2]} {
		if err := persistfs.ValidateDirectory(storagefiles.NewLayout(root).Generation(generation.ID)); err != nil {
			t.Fatalf("retained generation %d: %v", generation.ID, err)
		}
	}
}

func TestRecoverRejectsSemanticallyCorruptCandidateWithoutChangingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	generations := saveTestGenerations(t, ctx, root, idx, 2)
	rewriteGenerationState(t, root, generations[0], false, func(metadata *ssta.IndexState) {
		metadata.MaxAllocatedVectorID = 0
	})

	if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: generations[0]}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("SetCurrentGeneration() error = %v, want ErrCorrupt", err)
	}
	info, err := ReadCurrentMetadata(ctx, root, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if info.Generation.ID != generations[1].ID {
		t.Fatalf("current generation = %+v, want %+v", info.Generation, generations[1])
	}
}

func rewriteGenerationState(
	t *testing.T,
	root string,
	version Generation,
	updateCurrent bool,
	mutate func(*ssta.IndexState),
) {
	t.Helper()

	settings, err := storagefiles.NewSettings(storagefiles.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	config := settings.Limits.ManifestConfig()
	l := storagefiles.NewLayout(root)
	sstaBytes, err := os.ReadFile(l.Metadata(version.ID))
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := ssta.DecodeState(sstaBytes, settings.Limits.StateConfig())
	if err != nil {
		t.Fatal(err)
	}
	mutate(&metadata)
	sstaBytes, sstaRef, err := ssta.EncodeState(metadata, settings.Limits.StateConfig())
	if err != nil {
		t.Fatalf("encode structurally valid mutated state: %v", err)
	}
	if err := os.WriteFile(l.Metadata(version.ID), sstaBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	manifestData, err := os.ReadFile(l.Manifest(version.ID))
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := generationformat.DecodeManifest(manifestData, config)
	if err != nil {
		t.Fatal(err)
	}
	manifest.MetadataRef = sstaRef
	manifestData, _, err = generationformat.EncodeManifest(manifest, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(l.Manifest(version.ID), manifestData, 0o600); err != nil {
		t.Fatal(err)
	}
	if !updateCurrent {
		return
	}
	headData, err := generationformat.EncodeHead(generationformat.Head{
		GenerationID: version.ID,
		ManifestHash: sha256.Sum256(manifestData),
	}, settings.Limits.RecordLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(l.Current, headData, 0o600); err != nil {
		t.Fatal(err)
	}
}

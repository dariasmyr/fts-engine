package index

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/currentcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
)

func storeMetadataTestRow(vectorID VectorID, documentID document.ID, chunkID ChunkID) vectorRow {
	return vectorRow{
		VectorID: vectorID,
		Chunk: Ref{
			ID: chunkID, DocID: documentID, Field: document.DefaultField, EndByte: 1,
		},
	}
}

func TestMetadataOnlyOperationsRejectSemanticallyCorruptCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newStoreTestIndex(t)
	addTestSegment(t, ctx, idx)
	generations := saveTestGenerations(t, ctx, root, idx, 2)
	rewriteGenerationState(t, root, generations[1], true, func(metadata *storedState) {
		metadata.Segments[0].Rows[0].VectorID = 0
	})

	if _, err := Inspect(ctx, root, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Inspect() error = %v, want ErrCorrupt", err)
	}
	if _, err := readFixture(ctx, root, fixtureReadOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("readFixture() error = %v, want ErrCorrupt", err)
	}
	if _, err := pruneForTest(ctx, root, 1, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Prune() error = %v, want ErrCorrupt", err)
	}
	if _, err := writeFixture(ctx, root, idx, fixtureOptions{ExpectedCurrentGeneration: &generations[1]}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("writeFixture() error = %v, want ErrCorrupt", err)
	}
	if err := fsio.ValidateDirectory(storage.NewLayout(root).Generation(generations[0].ID)); err != nil {
		t.Fatalf("predecessor changed after rejected operations: %v", err)
	}
	if _, err := os.Lstat(storage.NewLayout(root).Generation(generations[1].ID + 1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected successor generation error = %v, want os.ErrNotExist", err)
	}
}

func TestMetadataOnlyOperationsRejectVectorFileSizeMismatch(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	idx := newStoreTestIndex(t)
	addTestSegment(t, ctx, idx)
	generations := saveTestGenerations(t, ctx, root, idx, 2)
	l := storage.NewLayout(root)
	// Preserve the actual object and its manifest refs; only the independently
	// valid SSTA row count changes. The fixture recomputes SSTA, manifest and head integrity.
	rewriteGenerationState(t, root, generations[1], true, func(metadata *storedState) {
		segment := &metadata.Segments[0]
		metadata.MaxAllocatedVectorID++
		segment.Rows = append(segment.Rows, storeMetadataTestRow(metadata.MaxAllocatedVectorID, "other", "other"))
	})
	if _, err := readFixture(ctx, root, fixtureReadOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("readFixture() = %v, want ErrCorrupt", err)
	}
	if _, err := Inspect(ctx, root, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Inspect() = %v, want ErrCorrupt", err)
	}
	if _, err := pruneForTest(ctx, root, 1, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("Prune() = %v, want ErrCorrupt", err)
	}
	if err := fsio.ValidateDirectory(l.Generation(generations[0].ID)); err != nil {
		t.Fatalf("predecessor changed: %v", err)
	}
}

func TestPruneDistinguishesHistoricalCorruptionFromBudget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		limits Limits
		want   error
	}{
		{name: "own capacity", want: ErrCorrupt},
		{name: "external budget", limits: Limits{MaxDocuments: 1}, want: ErrLimitExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			idx := newStoreTestIndex(t)
			if err := idx.AddDocument(ctx, "doc", []ChunkEmbedding{
				{Ref: storeMetadataTestRow(1, "doc", "one").Chunk, Embedding: []float32{1, 2}},
				{Ref: storeMetadataTestRow(2, "doc", "two").Chunk, Embedding: []float32{2, 3}},
			}); err != nil {
				t.Fatal(err)
			}
			if err := idx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			gens := saveTestGenerations(t, ctx, root, idx, 3)
			rewriteGenerationState(t, root, gens[1], false, func(metadata *storedState) {
				if tc.want == ErrCorrupt {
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
				if err := fsio.ValidateDirectory(storage.NewLayout(root).Generation(gens[n].ID)); err != nil {
					t.Fatal(err)
				}
			}
			_, err := os.Lstat(storage.NewLayout(root).Generation(gens[1].ID))
			if err != nil {
				t.Fatalf("historical generation: %v", err)
			}
		})
	}
}

func TestOpenChecksModelBeforeDomainRowValidation(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	client := newLineageTestClient(t)
	config, err := fixtureConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	semanticService, err := New(config.Index)
	if err != nil {
		t.Fatal(err)
	}
	if err := stageTestDocument(ctx, semanticService, "corrupt", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := semanticService.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	generation, err := writeFixture(ctx, root, semanticService, fixtureOptions{Pipeline: &config.Pipeline, ExpectedCurrentGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	rewriteGenerationState(t, root, generation, true, func(metadata *storedState) {
		metadata.Segments[0].Rows[0].VectorID = 0
	})

	model := client.Model()
	model.Revision += "-different"
	mismatch, err := embedding.NewClient(model, client.Embed)
	if err != nil {
		t.Fatal(err)
	}
	rightModel, wrongModel := client.Model(), mismatch.Model()
	if _, err := Open(ctx, root, OpenOptions{ExpectedModel: &rightModel}); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrInvalidSegment) {
		t.Fatalf("Load with matching model = %v, want domain row corruption", err)
	}
	if _, err := Open(ctx, root, OpenOptions{ExpectedModel: &wrongModel}); !errors.Is(err, ErrImmutableConfigMismatch) {
		t.Fatalf("Load with mismatched model = %v, want model error before row validation", err)
	}

	rewriteGenerationState(t, root, generation, true, func(metadata *storedState) {
		row := &metadata.Segments[0].Rows[0]
		row.VectorID = 1
		row.Chunk.Field = "" // Encodable on the wire, invalid in the domain.
	})
	if _, err := Open(ctx, root, OpenOptions{ExpectedModel: &wrongModel}); !errors.Is(err, ErrImmutableConfigMismatch) {
		t.Fatalf("Load with invalid reference and mismatched model = %v, want model error", err)
	}
	if _, err := Open(ctx, root, OpenOptions{ExpectedModel: &rightModel}); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrInvalidSegment) {
		t.Fatalf("Load with invalid reference and matching model = %v, want domain corruption", err)
	}
	if _, err := Inspect(ctx, root, Limits{}); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrInvalidSegment) {
		t.Fatalf("Inspect with invalid reference = %v, want domain corruption", err)
	}

	rewriteGenerationState(t, root, generation, true, func(metadata *storedState) {
		metadata.ID = IndexID{}
	})
	if _, err := Open(ctx, root, OpenOptions{ExpectedModel: &wrongModel}); !errors.Is(err, ErrCorrupt) || !errors.Is(err, ErrInternalState) {
		t.Fatalf("Load with invalid header = %v, want header corruption before model check", err)
	}
}

func TestPruneStopsOnSemanticallyCorruptHistory(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newStoreTestIndex(t)
	addTestSegment(t, ctx, idx)
	generations := saveTestGenerations(t, ctx, root, idx, 3)
	rewriteGenerationState(t, root, generations[1], false, func(metadata *storedState) {
		metadata.NextSegmentID = metadata.Segments[0].ID
	})

	result, err := pruneForTest(ctx, root, 2, Limits{})
	if !errors.Is(err, ErrCorrupt) || result != (PruneResult{}) {
		t.Fatalf("Prune = %+v, %v", result, err)
	}
	for _, generation := range generations {
		if err := fsio.ValidateDirectory(storage.NewLayout(root).Generation(generation.ID)); err != nil {
			t.Fatalf("retained generation %d: %v", generation.ID, err)
		}
	}
}

func TestRecoverRejectsSemanticallyCorruptCandidateWithoutChangingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newStoreTestIndex(t)
	addTestSegment(t, ctx, idx)
	generations := saveTestGenerations(t, ctx, root, idx, 2)
	rewriteGenerationState(t, root, generations[0], false, func(metadata *storedState) {
		metadata.MaxAllocatedVectorID = 0
	})

	generations[0].ManifestHash = testManifestHash(t, root, generations[0].ID)
	if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: generations[0]}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("RestoreGeneration() error = %v, want ErrCorrupt", err)
	}
	info, err := Inspect(ctx, root, Limits{})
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
	mutate func(*storedState),
) {
	t.Helper()

	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	config := settings.limits.manifestConfig()
	l := storage.NewLayout(root)
	sstaBytes, err := os.ReadFile(l.Metadata(version.ID))
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := decodeTestState(sstaBytes, settings.limits.stateConfig())
	if err != nil {
		t.Fatal(err)
	}
	mutate(&metadata)
	sstaBytes, sstaRef, err := encodeState(metadata, settings.limits.stateConfig())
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
	manifest, err := manifestcodec.Decode(manifestData, config)
	if err != nil {
		t.Fatal(err)
	}
	manifest.MetadataRef = sstaRef
	manifestData, _, err = manifestcodec.Encode(manifest, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(l.Manifest(version.ID), manifestData, 0o600); err != nil {
		t.Fatal(err)
	}
	if !updateCurrent {
		return
	}
	headData, err := currentcodec.Encode(currentcodec.Current{
		GenerationID: version.ID,
		ManifestHash: sha256.Sum256(manifestData),
	}, settings.limits.recordLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(l.Current, headData, 0o600); err != nil {
		t.Fatal(err)
	}
}

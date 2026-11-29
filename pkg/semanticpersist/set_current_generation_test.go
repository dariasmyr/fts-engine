package semanticpersist

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/generationstore"
)

func TestSetCurrentGenerationMakesValidatedGenerationCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := exportTestGenerations(t, ctx, root, newTestIndex(t), 2)

	cfg, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: Generation{ID: generations[0].ID}}); err != nil {
		t.Fatal(err)
	}
	head, err := storage.NewCurrentFile(storage.NewLayout(root), cfg).Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if head.GenerationID != generations[0].ID {
		t.Fatalf("current generation = %d, want %d", head.GenerationID, generations[0].ID)
	}
}

func TestSetCurrentGenerationRequiresExclusiveOperationLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := exportTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]
	lock, err := storage.AcquireOperationLock(storage.NewLayout(root).Lock)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: Generation{ID: generation.ID}}); !errors.Is(err, ErrLocked) {
		t.Fatalf("SetCurrentGeneration() error = %v, want ErrLocked", err)
	}
}

func TestSetCurrentGenerationRejectsDifferentIndexLineage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	current := exportTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]

	candidateMetadata, segmentIndexes, err := newTestIndex(t).CommittedData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := storage.NewSettings(storage.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	sstaBytes, sstaRef, err := prepareRevision(ctx, candidateMetadata, segmentIndexes, nil, cfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	const candidateID = 2
	if _, err := generationstore.New(storage.NewLayout(root), cfg).Write(
		ctx,
		candidateID,
		sstaBytes,
		sstaRef,
		candidateMetadata,
		nil,
	); err != nil {
		t.Fatal(err)
	}

	err = SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: Generation{ID: candidateID}})
	if !errors.Is(err, ErrIndexIdentityMismatch) {
		t.Fatalf("SetCurrentGeneration() error = %v, want ErrIndexIdentityMismatch", err)
	}
	head, err := storage.NewCurrentFile(storage.NewLayout(root), cfg).Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if head.GenerationID != current.ID {
		t.Fatalf("CURRENT generation = %d, want %d", head.GenerationID, current.ID)
	}
}

func TestSetCurrentGenerationRejectsCorruptCurrentWithoutPublishing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := exportTestGenerations(t, ctx, root, newTestIndex(t), 2)
	currentPath := storage.NewLayout(root).Current
	corrupt := []byte("corrupt CURRENT")
	if err := os.WriteFile(currentPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}

	err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: generations[0]})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("SetCurrentGeneration() error = %v, want ErrCorrupt", err)
	}
	after, err := os.ReadFile(currentPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, corrupt) {
		t.Fatalf("CURRENT changed after rejected recovery: %q", after)
	}
}

func TestSetCurrentGenerationRejectsMissingCurrentManifestWithoutPublishing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := exportTestGenerations(t, ctx, root, newTestIndex(t), 2)
	l := storage.NewLayout(root)
	currentData, err := os.ReadFile(l.Current)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(l.Manifest(generations[1].ID)); err != nil {
		t.Fatal(err)
	}

	err = SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: generations[0]})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("SetCurrentGeneration() error = %v, want ErrCorrupt", err)
	}
	after, err := os.ReadFile(l.Current)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, currentData) {
		t.Fatal("CURRENT changed after rejected recovery")
	}
}

func TestExportContinuesAfterRecoveringOlderGeneration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	index := newTestIndex(t)
	generations := exportTestGenerations(t, ctx, root, index, 2)

	if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: Generation{ID: generations[0].ID}}); err != nil {
		t.Fatal(err)
	}
	loadedResult, err := Load(ctx, root, LoadOptions{})
	loaded, loadedGeneration := loadedResult.Index, loadedResult.Generation
	if err != nil {
		t.Fatal(err)
	}
	next, err := ExportTo(ctx, root, loaded, ExportOptions{ExpectedGeneration: &loadedGeneration})
	if err != nil {
		t.Fatal(err)
	}
	if next.ID <= generations[1].ID {
		t.Fatalf("next generation = %d, want greater than %d", next.ID, generations[1].ID)
	}
}

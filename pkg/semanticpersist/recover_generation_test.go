package semanticpersist

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
)

func TestRecoverGenerationMakesValidatedGenerationCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := saveTestGenerations(t, ctx, root, newTestIndex(t), 2)

	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if err := RecoverGeneration(ctx, root, RecoverOptions{Generation: Generation{ID: generations[0].ID}}); err != nil {
		t.Fatal(err)
	}
	head, err := newCurrentFile(newLayout(root), cfg).read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if head.GenerationID != generations[0].ID {
		t.Fatalf("current generation = %d, want %d", head.GenerationID, generations[0].ID)
	}
}

func TestRecoverGenerationRequiresExclusiveOperationLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := saveTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]
	lock, err := storage.AcquireOperationLock(newLayout(root).lock)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	if err := RecoverGeneration(ctx, root, RecoverOptions{Generation: Generation{ID: generation.ID}}); !errors.Is(err, ErrLocked) {
		t.Fatalf("RecoverGeneration() error = %v, want ErrLocked", err)
	}
}

func TestRecoverGenerationRejectsDifferentIndexLineage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	current := saveTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]

	candidateState, err := newTestIndex(t).ExportState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	stateData, stateRef, err := encodeCommittedState(ctx, candidateState, nil, cfg.limits)
	if err != nil {
		t.Fatal(err)
	}
	const candidateID = 2
	if _, err := newGenerationFiles(newLayout(root), cfg).write(
		ctx,
		candidateID,
		stateData,
		stateRef,
		candidateState.Config.Dimensions,
		len(candidateState.Segments),
		nil,
	); err != nil {
		t.Fatal(err)
	}

	err = RecoverGeneration(ctx, root, RecoverOptions{Generation: Generation{ID: candidateID}})
	if !errors.Is(err, ErrIndexIdentityMismatch) {
		t.Fatalf("RecoverGeneration() error = %v, want ErrIndexIdentityMismatch", err)
	}
	head, err := newCurrentFile(newLayout(root), cfg).read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if head.GenerationID != current.ID {
		t.Fatalf("CURRENT generation = %d, want %d", head.GenerationID, current.ID)
	}
}

func TestRecoverGenerationRejectsCorruptCurrentWithoutPublishing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := saveTestGenerations(t, ctx, root, newTestIndex(t), 2)
	currentPath := newLayout(root).current
	corrupt := []byte("corrupt CURRENT")
	if err := os.WriteFile(currentPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}

	err := RecoverGeneration(ctx, root, RecoverOptions{Generation: generations[0]})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("RecoverGeneration() error = %v, want ErrCorrupt", err)
	}
	after, err := os.ReadFile(currentPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, corrupt) {
		t.Fatalf("CURRENT changed after rejected recovery: %q", after)
	}
}

func TestRecoverGenerationRejectsMissingCurrentManifestWithoutPublishing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := saveTestGenerations(t, ctx, root, newTestIndex(t), 2)
	l := newLayout(root)
	currentData, err := os.ReadFile(l.current)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(l.manifest(generations[1].ID)); err != nil {
		t.Fatal(err)
	}

	err = RecoverGeneration(ctx, root, RecoverOptions{Generation: generations[0]})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("RecoverGeneration() error = %v, want ErrCorrupt", err)
	}
	after, err := os.ReadFile(l.current)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, currentData) {
		t.Fatal("CURRENT changed after rejected recovery")
	}
}

func TestSaveContinuesAfterRecoveringOlderGeneration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	index := newTestIndex(t)
	generations := saveTestGenerations(t, ctx, root, index, 2)

	if err := RecoverGeneration(ctx, root, RecoverOptions{Generation: Generation{ID: generations[0].ID}}); err != nil {
		t.Fatal(err)
	}
	loaded, loadedGeneration, err := Load(ctx, root, LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	next, err := Save(ctx, root, loaded, SaveOptions{ExpectedGeneration: &loadedGeneration})
	if err != nil {
		t.Fatal(err)
	}
	if next.ID <= generations[1].ID {
		t.Fatalf("next generation = %d, want greater than %d", next.ID, generations[1].ID)
	}
}

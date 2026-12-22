package index

import (
	"bytes"
	"context"
	"errors"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
	"os"
	"testing"
)

func TestRestoreGenerationMakesValidatedGenerationCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 2)

	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: Generation{ID: generations[0].ID}}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("restore without manifest hash: %v", err)
	}
	if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: generations[0]}); err != nil {
		t.Fatal(err)
	}
	head, err := readTestCurrent(ctx, root, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if head.GenerationID != generations[0].ID {
		t.Fatalf("current generation = %d, want %d", head.GenerationID, generations[0].ID)
	}
}

func TestRestoreGenerationRequiresExclusiveOperationLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 1)[0]
	lock, err := acquireStoreLock(storage.NewLayout(root))
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: generation}); !errors.Is(err, ErrLocked) {
		t.Fatalf("RestoreGeneration() error = %v, want ErrLocked", err)
	}
}

func TestRestoreGenerationReturnsNotExistForMissingCandidate(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	root := t.TempDir()
	current := saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 1)[0]
	assertMissing := func(t *testing.T, id uint64) {
		t.Helper()
		err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: Generation{ID: id, ManifestHash: current.ManifestHash}})
		if !errors.Is(err, os.ErrNotExist) || errors.Is(err, ErrCorrupt) {
			t.Fatalf("RestoreGeneration() error = %v, want os.ErrNotExist without ErrCorrupt", err)
		}
	}
	t.Run("missing directory", func(t *testing.T) {
		assertMissing(t, current.ID+1)
	})
	t.Run("missing manifest", func(t *testing.T) {
		id := current.ID + 2
		if err := os.Mkdir(storage.NewLayout(root).Generation(id), 0o700); err != nil {
			t.Fatal(err)
		}
		assertMissing(t, id)
	})
}

func TestRestoreGenerationRejectsDifferentIndexLineage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	current := saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 1)[0]

	candidateMetadata, err := capture(ctx, newStoreTestIndex(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	state, err := prepareState(ctx, candidateMetadata, nil, cfg.limits)
	if err != nil {
		t.Fatal(err)
	}
	const candidateID = 2
	if err := withTestLock(root, requireExisting, cfg, func(op *lockedDirectory) error {
		_, err := op.writeGeneration(ctx, candidateID, Generation{}, state, nil)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	err = RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: Generation{ID: candidateID, ManifestHash: testManifestHash(t, root, candidateID)}})
	if !errors.Is(err, ErrIndexIdentityMismatch) {
		t.Fatalf("RestoreGeneration() error = %v, want ErrIndexIdentityMismatch", err)
	}
	head, err := readTestCurrent(ctx, root, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if head.GenerationID != current.ID {
		t.Fatalf("CURRENT generation = %d, want %d", head.GenerationID, current.ID)
	}
}

func TestRestoreGenerationRejectsCorruptCurrentWithoutPublishing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 2)
	currentPath := storage.NewLayout(root).Current
	corrupt := []byte("corrupt CURRENT")
	if err := os.WriteFile(currentPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}

	err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: generations[0]})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("RestoreGeneration() error = %v, want ErrCorrupt", err)
	}
	after, err := os.ReadFile(currentPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, corrupt) {
		t.Fatalf("CURRENT changed after rejected recovery: %q", after)
	}
}

func TestRestoreGenerationRejectsMissingCurrentManifestWithoutPublishing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 2)
	l := storage.NewLayout(root)
	currentData, err := os.ReadFile(l.Current)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(l.Manifest(generations[1].ID)); err != nil {
		t.Fatal(err)
	}

	err = RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: generations[0]})
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("RestoreGeneration() error = %v, want ErrCorrupt", err)
	}
	after, err := os.ReadFile(l.Current)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, currentData) {
		t.Fatal("CURRENT changed after rejected recovery")
	}
}

func TestStoreCommitAfterRestoringOlderGeneration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	index := newStoreTestIndex(t)
	generations := saveTestGenerations(t, ctx, root, index, 2)

	if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: generations[0]}); err != nil {
		t.Fatal(err)
	}
	store := openTestRoot(t, root)
	if err := stageTestDocument(ctx, store.Index(), "new", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := store.Index().Commit(ctx); err != nil {
		t.Fatal(err)
	}
	next := store.Status().Generation
	if next.ID <= generations[1].ID {
		t.Fatalf("next generation = %d, want greater than %d", next.ID, generations[1].ID)
	}
}

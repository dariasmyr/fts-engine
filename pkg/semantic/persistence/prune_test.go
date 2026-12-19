package persistence

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func TestPruneRetainsCurrentAndLatestValidGenerations(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	generations := saveTestGenerations(t, ctx, root, idx, 3)

	result, err := pruneForTest(ctx, root, 2, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedGenerations != 1 {
		t.Fatalf("removed generations = %d, want 1", result.RemovedGenerations)
	}
	if _, err := os.Lstat(newLayout(root).generation(generations[0].ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oldest generation error = %v, want os.ErrNotExist", err)
	}
	for _, generation := range generations[1:] {
		if err := fsio.ValidateDirectory(newLayout(root).generation(generation.ID)); err != nil {
			t.Fatalf("retained generation %d: %v", generation.ID, err)
		}
	}
	if _, err := readFixture(ctx, root, fixtureReadOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestPruneRejectsCorruptRequiredAncestorBeforeDeletion(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := saveTestGenerations(t, ctx, root, newTestIndex(t), 3)
	if err := os.WriteFile(newLayout(root).manifest(generations[1].ID), []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	result, err := pruneForTest(ctx, root, 2, Limits{})
	if !errors.Is(err, ErrCorrupt) || result != (PruneResult{}) {
		t.Fatalf("Prune = %+v, %v", result, err)
	}
	for _, generation := range generations {
		if err := fsio.ValidateDirectory(newLayout(root).generation(generation.ID)); err != nil {
			t.Fatalf("retained generation %d: %v", generation.ID, err)
		}
	}
}

func TestPrunePreservesReusedSegmentObject(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	idx := newTestIndex(t)
	addTestSegment(t, ctx, idx)
	saveTestGenerations(t, ctx, root, idx, 2)

	entries, err := os.ReadDir(newLayout(root).segments)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || !validObjectID(entries[0].Name()) {
		t.Fatalf("segment entries = %v, want one object", entries)
	}
	objectPath := newLayout(root).segment(entries[0].Name())

	result, err := pruneForTest(ctx, root, 1, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if result.RemovedGenerations != 1 || result.RemovedSegmentObjects != 0 {
		t.Fatalf("result = %+v, want one generation and no objects removed", result)
	}
	if err := fsio.ValidateDirectory(objectPath); err != nil {
		t.Fatalf("reused object: %v", err)
	}
}

func TestPruneRejectsCorruptCurrentBeforeDeletion(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := saveTestGenerations(t, ctx, root, newTestIndex(t), 2)
	if err := os.WriteFile(newLayout(root).manifest(generations[1].ID), []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := pruneForTest(ctx, root, 1, Limits{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Prune error = %v, want ErrCorrupt", err)
	}
	if err := fsio.ValidateDirectory(newLayout(root).generation(generations[0].ID)); err != nil {
		t.Fatalf("older generation was changed: %v", err)
	}
}

func TestPruneRemovesRecognizedOrphansAndTempsOnly(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	gens := saveTestGenerations(t, ctx, root, newTestIndex(t), 3)
	if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: gens[0]}); err != nil {
		t.Fatal(err)
	}
	l := newLayout(root)

	makeKnownContainer(t, filepath.Join(l.generations, ".tmp-gen-test"), manifestFileName, metadataFileName)
	makeKnownContainer(t, filepath.Join(l.segments, ".tmp-seg-test"), vectorsFileName, graphFileName)
	orphanObject := "seg-" + strings.Repeat("a", 64)
	makeKnownContainer(t, l.segment(orphanObject), vectorsFileName, graphFileName)
	rootTemp := filepath.Join(root, ".tmp-current-test")
	if err := os.WriteFile(rootTemp, []byte("temp"), 0o600); err != nil {
		t.Fatal(err)
	}

	unknownRoot := filepath.Join(root, "notes.txt")
	unknownGeneration := filepath.Join(l.generations, "keep-me")
	unknownObject := filepath.Join(l.segments, "keep-me")
	for _, path := range []string{unknownRoot, unknownGeneration, unknownObject} {
		if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	blockedGeneration := l.generation(3)
	if err := os.WriteFile(filepath.Join(blockedGeneration, "unknown"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	symlink := filepath.Join(l.segments, ".tmp-seg-link")
	if err := os.Symlink(unknownRoot, symlink); err != nil {
		t.Fatal(err)
	}

	result, err := pruneForTest(ctx, root, 1, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if result != (PruneResult{RemovedGenerations: 1, RemovedSegmentObjects: 1, RemovedTemporaryEntries: 3}) {
		t.Fatalf("result = %+v", result)
	}
	for _, path := range []string{l.generation(2), filepath.Join(l.generations, ".tmp-gen-test"), filepath.Join(l.segments, ".tmp-seg-test"), l.segment(orphanObject), rootTemp} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("removed path %q error = %v, want os.ErrNotExist", path, err)
		}
	}
	for _, path := range []string{unknownRoot, unknownGeneration, unknownObject, blockedGeneration, symlink} {
		if _, err := os.Lstat(path); err != nil {
			t.Fatalf("preserved path %q: %v", path, err)
		}
	}
}

func TestPruneCancellationDoesNotDelete(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	generations := saveTestGenerations(t, context.Background(), root, newTestIndex(t), 2)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := pruneForTest(ctx, root, 1, Limits{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Prune error = %v, want context.Canceled", err)
	}
	for _, generation := range generations {
		if err := fsio.ValidateDirectory(newLayout(root).generation(generation.ID)); err != nil {
			t.Fatalf("generation %d was changed: %v", generation.ID, err)
		}
	}
}

func TestPruneRequiresExclusiveOperationLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generations := saveTestGenerations(t, ctx, root, newTestIndex(t), 2)
	lock, err := acquireOperationLock(newLayout(root).lock)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	if _, err := pruneForTest(ctx, root, 1, Limits{}); !errors.Is(err, ErrLocked) {
		t.Fatalf("Prune error = %v, want ErrLocked", err)
	}
	for _, generation := range generations {
		if err := fsio.ValidateDirectory(newLayout(root).generation(generation.ID)); err != nil {
			t.Fatalf("generation %d was changed: %v", generation.ID, err)
		}
	}
}

func TestOpenRequiresExclusiveOperationLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	saveTestGenerations(t, ctx, root, newTestIndex(t), 1)
	lock, err := acquireOperationLock(newLayout(root).lock)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	if _, err := Open(ctx, root, OpenOptions{}); !errors.Is(err, ErrLocked) {
		t.Fatalf("Open() error = %v, want ErrLocked", err)
	}
}

func TestStoreCommitRequiresExclusiveOperationLock(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	store := testStore(t, root)
	if err := stageTestDocument(ctx, store.Index(), "pending", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	lock, err := acquireOperationLock(newLayout(root).lock)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	if err := store.Index().Commit(ctx); !errors.Is(err, ErrLocked) {
		t.Fatalf("Commit() error = %v, want ErrLocked", err)
	}
}

func TestPruneRejectsInvalidOptions(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	saveTestGenerations(t, context.Background(), root, newTestIndex(t), 1)
	tests := []struct {
		name      string
		retention int
		limits    Limits
	}{
		{name: "zero retention"},
		{name: "negative retention", retention: -1},
		{name: "limits", retention: 1, limits: Limits{MaxFileBytes: ^uint64(0)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := pruneForTest(context.Background(), root, tt.retention, tt.limits); err == nil {
				t.Fatal("Prune error = nil, want error")
			}
		})
	}
}

func saveTestGenerations(t *testing.T, ctx context.Context, root string, idx *index.Index, count int) []Generation {
	t.Helper()

	result := make([]Generation, 0, count)
	expected := Generation{}
	for range count {
		generation, err := writeFixture(ctx, root, idx, fixtureOptions{ExpectedCurrentGeneration: &expected})
		if err != nil {
			t.Fatal(err)
		}
		result = append(result, generation)
		expected = generation
	}
	return result
}

func pruneForTest(
	ctx context.Context,
	root string,
	retainGenerations int,
	limits Limits,
) (PruneResult, error) {
	return Prune(ctx, root, PruneOptions{
		RetainGenerations: retainGenerations,
		Limits:            limits,
	})
}

func newTestIndex(t *testing.T) *index.Index {
	t.Helper()

	idx, err := index.New(index.Config{
		Dimensions: 2,

		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 16},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 2},
			Search:    index.SearchLimits{MaxResults: 4, MaxCandidateChunks: 16, MaxChunksPerResult: 2},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

func addTestSegment(t *testing.T, ctx context.Context, idx *index.Index) {
	t.Helper()

	err := idx.AddDocument(ctx, "doc", []index.ChunkEmbedding{{
		Ref:       index.Ref{ID: "chunk", DocID: document.ID("doc"), Field: document.DefaultField, EndByte: 1},
		Embedding: []float32{1, 2},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func makeKnownContainer(t *testing.T, path string, names ...string) {
	t.Helper()

	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(path, name), []byte("test"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

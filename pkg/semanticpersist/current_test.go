package semanticpersist

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

func TestOpenCurrentGeneration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := saveTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]
	cfg, err := storagefiles.NewSettings(storagefiles.Limits{})
	if err != nil {
		t.Fatal(err)
	}

	persisted, err := storage.OpenCurrentGeneration(ctx, storagefiles.NewLayout(root), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.ID != generation.ID {
		t.Fatalf("opened generation = %d, want %d", persisted.ID, generation.ID)
	}
}

func TestOpenCurrentGenerationErrorClassification(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*testing.T, storagefiles.Layout, Generation, storagefiles.Settings)
		want   error
	}{
		{
			name: "missing CURRENT",
			mutate: func(t *testing.T, l storagefiles.Layout, _ Generation, _ storagefiles.Settings) {
				t.Helper()
				if err := os.Remove(l.Current); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCurrentMissing,
		},
		{
			name: "missing generation",
			mutate: func(t *testing.T, l storagefiles.Layout, generation Generation, _ storagefiles.Settings) {
				t.Helper()
				if err := os.RemoveAll(l.Generation(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "missing manifest",
			mutate: func(t *testing.T, l storagefiles.Layout, generation Generation, _ storagefiles.Settings) {
				t.Helper()
				if err := os.Remove(l.Manifest(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "directory instead of manifest",
			mutate: func(t *testing.T, l storagefiles.Layout, generation Generation, _ storagefiles.Settings) {
				t.Helper()
				path := l.Manifest(generation.ID)
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(path, 0o700); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "missing state",
			mutate: func(t *testing.T, l storagefiles.Layout, generation Generation, _ storagefiles.Settings) {
				t.Helper()
				if err := os.Remove(l.Metadata(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "wrong manifest hash",
			mutate: func(t *testing.T, l storagefiles.Layout, generation Generation, cfg storagefiles.Settings) {
				t.Helper()
				if err := storage.NewCurrentFile(l, cfg).Replace(t.Context(), generationHead(generation.ID, sha256.Sum256([]byte("wrong manifest")))); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			root := t.TempDir()
			generation := saveTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]
			cfg, err := storagefiles.NewSettings(storagefiles.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			l := storagefiles.NewLayout(root)
			tt.mutate(t, l, generation, cfg)

			_, err = storage.OpenCurrentGeneration(ctx, l, cfg)
			if !errors.Is(err, tt.want) {
				t.Fatalf("storage.OpenCurrentGeneration() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestStrictCurrentConsumersRejectMissingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	saveTestGenerations(t, ctx, root, newTestIndex(t), 1)
	if err := os.Remove(storagefiles.NewLayout(root).Current); err != nil {
		t.Fatal(err)
	}

	if _, err := Load(ctx, root, LoadOptions{}); !errors.Is(err, ErrCurrentMissing) {
		t.Fatalf("Load() error = %v, want ErrCurrentMissing", err)
	}
	if _, err := ReadCurrentMetadata(ctx, root, Limits{}); !errors.Is(err, ErrCurrentMissing) {
		t.Fatalf("ReadCurrentMetadata() error = %v, want ErrCurrentMissing", err)
	}
	if _, err := Prune(ctx, root, PruneOptions{RetainGenerations: 1}); !errors.Is(err, ErrCurrentMissing) {
		t.Fatalf("Prune() error = %v, want ErrCurrentMissing", err)
	}
}

func TestSaveTreatsOnlyMissingCurrentAsNoCurrentGeneration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	index := newTestIndex(t)
	previous := saveTestGenerations(t, ctx, root, index, 1)[0]
	l := storagefiles.NewLayout(root)
	if err := os.Remove(l.Current); err != nil {
		t.Fatal(err)
	}
	if _, err := Save(ctx, root, index, SaveOptions{ExpectedCurrentGeneration: &previous}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Save() with stale generation error = %v, want ErrStaleGeneration", err)
	}

	next, err := Save(ctx, root, index, SaveOptions{ExpectedCurrentGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	if next.ID <= previous.ID {
		t.Fatalf("next generation = %d, want greater than %d", next.ID, previous.ID)
	}

	if err := os.Remove(l.Manifest(next.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := Save(ctx, root, index, SaveOptions{ExpectedCurrentGeneration: &next}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Save() with missing current manifest error = %v, want ErrCorrupt", err)
	}
}

func TestSetCurrentGenerationAllowsMissingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := saveTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]
	l := storagefiles.NewLayout(root)
	if err := os.Remove(l.Current); err != nil {
		t.Fatal(err)
	}

	if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: generation}); err != nil {
		t.Fatal(err)
	}
	cfg, err := storagefiles.NewSettings(storagefiles.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	current, err := storage.OpenCurrentGeneration(ctx, l, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if current.ID != generation.ID {
		t.Fatalf("CURRENT generation = %d, want %d", current.ID, generation.ID)
	}
}

func generationHead(id uint64, hash [sha256.Size]byte) generationformat.Head {
	return generationformat.Head{GenerationID: id, ManifestHash: hash}
}

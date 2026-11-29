package semanticpersist

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

func TestOpenCurrentGeneration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := saveTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}

	head, persisted, err := openCurrentGeneration(ctx, newLayout(root), cfg)
	if err != nil {
		t.Fatal(err)
	}
	if head.GenerationID != generation.ID || persisted.id != generation.ID {
		t.Fatalf("opened generation = head %d persisted %d, want %d", head.GenerationID, persisted.id, generation.ID)
	}
}

func TestOpenCurrentGenerationErrorClassification(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*testing.T, layout, Generation, settings)
		want   error
	}{
		{
			name: "missing CURRENT",
			mutate: func(t *testing.T, l layout, _ Generation, _ settings) {
				t.Helper()
				if err := os.Remove(l.current); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCurrentMissing,
		},
		{
			name: "missing generation",
			mutate: func(t *testing.T, l layout, generation Generation, _ settings) {
				t.Helper()
				if err := os.RemoveAll(l.generation(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "missing manifest",
			mutate: func(t *testing.T, l layout, generation Generation, _ settings) {
				t.Helper()
				if err := os.Remove(l.manifest(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "missing state",
			mutate: func(t *testing.T, l layout, generation Generation, _ settings) {
				t.Helper()
				if err := os.Remove(l.state(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "wrong manifest hash",
			mutate: func(t *testing.T, l layout, generation Generation, cfg settings) {
				t.Helper()
				if err := newCurrentFile(l, cfg).replace(generationHead(generation.ID, sha256.Sum256([]byte("wrong manifest")))); err != nil {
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
			cfg, err := newSettings(Limits{})
			if err != nil {
				t.Fatal(err)
			}
			l := newLayout(root)
			tt.mutate(t, l, generation, cfg)

			_, _, err = openCurrentGeneration(ctx, l, cfg)
			if !errors.Is(err, tt.want) {
				t.Fatalf("openCurrentGeneration() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestStrictCurrentConsumersRejectMissingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	saveTestGenerations(t, ctx, root, newTestIndex(t), 1)
	if err := os.Remove(newLayout(root).current); err != nil {
		t.Fatal(err)
	}

	if _, _, err := Load(ctx, root, LoadOptions{}); !errors.Is(err, ErrCurrentMissing) {
		t.Fatalf("Load() error = %v, want ErrCurrentMissing", err)
	}
	if _, err := Inspect(ctx, root, LoadOptions{}); !errors.Is(err, ErrCurrentMissing) {
		t.Fatalf("Inspect() error = %v, want ErrCurrentMissing", err)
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
	l := newLayout(root)
	if err := os.Remove(l.current); err != nil {
		t.Fatal(err)
	}
	if _, err := Save(ctx, root, index, SaveOptions{ExpectedGeneration: &previous}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("Save() with stale generation error = %v, want ErrStaleGeneration", err)
	}

	next, err := Save(ctx, root, index, SaveOptions{ExpectedGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	if next.ID <= previous.ID {
		t.Fatalf("next generation = %d, want greater than %d", next.ID, previous.ID)
	}

	if err := os.Remove(l.manifest(next.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := Save(ctx, root, index, SaveOptions{ExpectedGeneration: &next}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Save() with missing current manifest error = %v, want ErrCorrupt", err)
	}
}

func TestRecoverGenerationAllowsMissingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := saveTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]
	l := newLayout(root)
	if err := os.Remove(l.current); err != nil {
		t.Fatal(err)
	}

	if err := RecoverGeneration(ctx, root, RecoverOptions{Generation: generation}); err != nil {
		t.Fatal(err)
	}
	cfg, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	head, _, err := openCurrentGeneration(ctx, l, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if head.GenerationID != generation.ID {
		t.Fatalf("CURRENT generation = %d, want %d", head.GenerationID, generation.ID)
	}
}

func generationHead(id uint64, hash [sha256.Size]byte) generationformat.Head {
	return generationformat.Head{GenerationID: id, ManifestHash: hash}
}

package semanticpersist

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
)

func TestReadCurrentMetadataFollowsCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := saveTestGenerations(t, ctx, root, newTestIndex(t), 1)[0]
	persisted, err := ReadCurrentMetadata(ctx, root, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Generation != generation {
		t.Fatalf("opened generation = %d, want %d", persisted.Generation.ID, generation.ID)
	}
}

func TestReadCurrentMetadataCurrentErrorClassification(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*testing.T, storage.Layout, Generation, storage.Settings)
		want   error
	}{
		{
			name: "missing CURRENT",
			mutate: func(t *testing.T, l storage.Layout, _ Generation, _ storage.Settings) {
				t.Helper()
				if err := os.Remove(l.Current); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCurrentMissing,
		},
		{
			name: "missing generation",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ storage.Settings) {
				t.Helper()
				if err := os.RemoveAll(l.Generation(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "missing manifest",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ storage.Settings) {
				t.Helper()
				if err := os.Remove(l.Manifest(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "directory instead of manifest",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ storage.Settings) {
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
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ storage.Settings) {
				t.Helper()
				if err := os.Remove(l.Metadata(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "wrong manifest hash",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, cfg storage.Settings) {
				t.Helper()
				head := generationformat.Head{GenerationID: generation.ID, ManifestHash: sha256.Sum256([]byte("wrong manifest"))}
				if err := replaceTestCurrent(t.Context(), l.Root, cfg, head); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "manifest hash mismatch takes priority over unsupported version",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ storage.Settings) {
				t.Helper()
				path := l.Manifest(generation.ID)
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				binary.LittleEndian.PutUint16(data[4:6], 0xffff)
				footer := len(data) - 4
				binary.LittleEndian.PutUint32(data[footer:], crc32.ChecksumIEEE(data[:footer]))
				if err := os.WriteFile(path, data, 0o600); err != nil {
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
			cfg, err := storage.NewSettings(storage.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			l := storage.NewLayout(root)
			tt.mutate(t, l, generation, cfg)

			_, err = ReadCurrentMetadata(ctx, root, Limits{})
			if !errors.Is(err, tt.want) {
				t.Fatalf("ReadCurrentMetadata() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestStrictCurrentConsumersRejectMissingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	saveTestGenerations(t, ctx, root, newTestIndex(t), 1)
	if err := os.Remove(storage.NewLayout(root).Current); err != nil {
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
	l := storage.NewLayout(root)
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
	l := storage.NewLayout(root)
	if err := os.Remove(l.Current); err != nil {
		t.Fatal(err)
	}

	if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: generation}); err != nil {
		t.Fatal(err)
	}
	current, err := ReadCurrentMetadata(ctx, root, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if current.Generation != generation {
		t.Fatalf("CURRENT generation = %d, want %d", current.Generation.ID, generation.ID)
	}
}

func replaceTestCurrent(ctx context.Context, root string, cfg storage.Settings, head generationformat.Head) error {
	return storage.WithOperation(root, storage.Existing, cfg, func(op *storage.Operation) error {
		return op.ReplaceCurrent(ctx, head)
	})
}

func readTestCurrentHead(ctx context.Context, root string, cfg storage.Settings) (generationformat.Head, error) {
	return storage.WithOperationResult(root, storage.Existing, cfg, func(op *storage.Operation) (generationformat.Head, error) {
		return op.ReadCurrentHead(ctx)
	})
}

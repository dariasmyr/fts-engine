package persistence

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/currentcodec"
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
			name: "directory instead of manifest",
			mutate: func(t *testing.T, l layout, generation Generation, _ settings) {
				t.Helper()
				path := l.manifest(generation.ID)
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
			mutate: func(t *testing.T, l layout, generation Generation, _ settings) {
				t.Helper()
				if err := os.Remove(l.metadata(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "wrong manifest hash",
			mutate: func(t *testing.T, l layout, generation Generation, cfg settings) {
				t.Helper()
				head := currentcodec.Current{GenerationID: generation.ID, ManifestHash: sha256.Sum256([]byte("wrong manifest"))}
				if err := replaceTestCurrent(t.Context(), l.root, cfg, head); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "manifest hash mismatch takes priority over unsupported version",
			mutate: func(t *testing.T, l layout, generation Generation, _ settings) {
				t.Helper()
				path := l.manifest(generation.ID)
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
			cfg, err := newSettings(Limits{})
			if err != nil {
				t.Fatal(err)
			}
			l := newLayout(root)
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
	if err := os.Remove(newLayout(root).current); err != nil {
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
	l := newLayout(root)
	if err := os.Remove(l.current); err != nil {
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

	if err := os.Remove(l.manifest(next.ID)); err != nil {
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
	l := newLayout(root)
	if err := os.Remove(l.current); err != nil {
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

func replaceTestCurrent(ctx context.Context, root string, cfg settings, head currentcodec.Current) error {
	return withTestLock(root, requireExisting, cfg, func(op *lockedDirectory) error {
		return op.replaceCurrent(ctx, head)
	})
}

func readTestCurrent(ctx context.Context, root string, cfg settings) (currentcodec.Current, error) {
	return withLockedDirectory(root, requireExisting, cfg, func(op *lockedDirectory) (currentcodec.Current, error) {
		return readCurrent(ctx, op.layout, op.limits)
	})
}

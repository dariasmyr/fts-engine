package index

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/currentcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
)

func TestInspectFollowsCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 1)[0]
	persisted, err := Inspect(ctx, root, Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Generation != generation {
		t.Fatalf("opened generation = %d, want %d", persisted.Generation.ID, generation.ID)
	}
}

func TestInspectCurrentErrorClassification(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*testing.T, storage.Layout, Generation, settings)
		want   error
	}{
		{
			name: "missing CURRENT",
			mutate: func(t *testing.T, l storage.Layout, _ Generation, _ settings) {
				t.Helper()
				if err := os.Remove(l.Current); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCurrentMissing,
		},
		{
			name: "missing generation",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ settings) {
				t.Helper()
				if err := os.RemoveAll(l.Generation(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "missing manifest",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ settings) {
				t.Helper()
				if err := os.Remove(l.Manifest(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "directory instead of manifest",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ settings) {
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
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ settings) {
				t.Helper()
				if err := os.Remove(l.Metadata(generation.ID)); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "wrong manifest hash",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, cfg settings) {
				t.Helper()
				head := currentcodec.Current{GenerationID: generation.ID, ManifestHash: sha256.Sum256([]byte("wrong manifest"))}
				if err := replaceTestCurrent(t.Context(), l.Root, cfg, head); err != nil {
					t.Fatal(err)
				}
			},
			want: ErrCorrupt,
		},
		{
			name: "manifest hash mismatch takes priority over unsupported version",
			mutate: func(t *testing.T, l storage.Layout, generation Generation, _ settings) {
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
			generation := saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 1)[0]
			cfg, err := newSettings(Limits{})
			if err != nil {
				t.Fatal(err)
			}
			l := storage.NewLayout(root)
			tt.mutate(t, l, generation, cfg)

			_, err = Inspect(ctx, root, Limits{})
			if !errors.Is(err, tt.want) {
				t.Fatalf("Inspect() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestStrictCurrentConsumersRejectMissingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 1)
	if err := os.Remove(storage.NewLayout(root).Current); err != nil {
		t.Fatal(err)
	}

	if _, err := readFixture(ctx, root, fixtureReadOptions{}); !errors.Is(err, ErrCurrentMissing) {
		t.Fatalf("readFixture() error = %v, want ErrCurrentMissing", err)
	}
	if _, err := Inspect(ctx, root, Limits{}); !errors.Is(err, ErrCurrentMissing) {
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
	index := newStoreTestIndex(t)
	previous := saveTestGenerations(t, ctx, root, index, 1)[0]
	l := storage.NewLayout(root)
	if err := os.Remove(l.Current); err != nil {
		t.Fatal(err)
	}
	if _, err := writeFixture(ctx, root, index, fixtureOptions{ExpectedCurrentGeneration: &previous}); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("writeFixture() with stale generation error = %v, want ErrStaleGeneration", err)
	}

	next, err := writeFixture(ctx, root, index, fixtureOptions{ExpectedCurrentGeneration: &Generation{}})
	if err != nil {
		t.Fatal(err)
	}
	if next.ID <= previous.ID {
		t.Fatalf("next generation = %d, want greater than %d", next.ID, previous.ID)
	}

	if err := os.Remove(l.Manifest(next.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := writeFixture(ctx, root, index, fixtureOptions{ExpectedCurrentGeneration: &next}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("writeFixture() with missing current manifest error = %v, want ErrCorrupt", err)
	}
}

func TestRestoreGenerationAllowsMissingCurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	root := t.TempDir()
	generation := saveTestGenerations(t, ctx, root, newStoreTestIndex(t), 1)[0]
	l := storage.NewLayout(root)
	if err := os.Remove(l.Current); err != nil {
		t.Fatal(err)
	}

	if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: generation}); err != nil {
		t.Fatal(err)
	}
	current, err := Inspect(ctx, root, Limits{})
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

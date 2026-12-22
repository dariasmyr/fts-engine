package index

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func TestInvalidStorageArgumentsDoNotReportCorruption(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "absent")
	cfg := newStoreTestIndex(t).Config()
	_, openErr := Open(ctx, "", OpenOptions{})
	_, inspectErr := Inspect(ctx, "", Limits{})
	_, createErr := Create(ctx, "", cfg, CreateOptions{})
	_, pruneErr := Prune(ctx, root, PruneOptions{})
	restoreErr := RestoreGeneration(ctx, root, RestoreGenerationOptions{})
	for op, err := range map[string]error{
		"Open": openErr, "Inspect": inspectErr, "Create": createErr,
		"Prune": pruneErr, "RestoreGeneration": restoreErr,
	} {
		if !errors.Is(err, os.ErrInvalid) || errors.Is(err, ErrCorrupt) || errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s: expected argument error before storage access, got %v", op, err)
		}
	}

	_, err := Create(ctx, root, cfg, CreateOptions{Pipeline: &PipelineContract{}})
	if !errors.Is(err, ErrInvalidConfig) || errors.Is(err, ErrCorrupt) {
		t.Fatalf("Create with invalid pipeline: %v", err)
	}
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid Create touched storage: %v", err)
	}
}

func TestInvalidChunkIdentifiesPositionAndPreservesCause(t *testing.T) {
	idx := newStoreTestIndex(t)
	chunks := []ChunkEmbedding{testChunk("a", "1", 1, 0), testChunk("a", "2", 0, 1)}
	chunks[1].Ref.StartByte = chunks[1].Ref.EndByte + 1
	err := idx.AddDocument(t.Context(), "a", chunks)
	if !errors.Is(err, ErrInvalidBatch) || !errors.Is(err, ErrInvalidRange) || !strings.Contains(err.Error(), "chunk 1") {
		t.Fatalf("expected batch and range errors at chunk 1, got %v", err)
	}
	if _, pending := idx.CommittedStatistics(); pending || idx.Statistics().LiveVectors != 0 {
		t.Fatal("invalid batch was partially staged")
	}
}

func TestVectorErrorsIdentifyInputAndCause(t *testing.T) {
	idx := newStoreTestIndex(t)
	chunks := []ChunkEmbedding{testChunk("a", "1", 1, 0), testChunk("a", "2", 1)}
	err := idx.AddDocument(t.Context(), "a", chunks)
	if !errors.Is(err, ErrInvalidBatch) || !errors.Is(err, vector.ErrDimensionMismatch) ||
		!strings.Contains(err.Error(), "chunk 1") || !strings.Contains(err.Error(), "got 1, want 2") {
		t.Fatalf("AddDocument lost chunk or dimensions: %v", err)
	}

	_, err = idx.Search(t.Context(), [][]float32{{0, 0}}, 1, QueryConfig{})
	if !errors.Is(err, ErrInvalidQuery) || !errors.Is(err, vector.ErrZeroNorm) ||
		!strings.Contains(err.Error(), "query vector 0") {
		t.Fatalf("Search lost query position or cause: %v", err)
	}
}

func TestStorageCategoryPreservesMessageAndCause(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		source error
		want   error
	}{
		{name: "metadata", source: record.ErrLimitExceeded, want: ErrLimitExceeded},
		{name: "file size", source: fsio.ErrLimitExceeded, want: ErrLimitExceeded},
		{name: "digest", source: fsio.ErrDigestMismatch, want: ErrCorrupt},
		{name: "symlink", source: fsio.ErrSymlink, want: ErrSymlink},
		{name: "corrupt", source: hnsw.ErrCorruptGraph, want: ErrCorrupt},
		{name: "unsupported version", source: hnsw.ErrUnsupportedGraphVersion, want: ErrUnsupportedVersion},
		{name: "limit exceeded", source: hnsw.ErrGraphLimitExceeded, want: ErrLimitExceeded},
		{name: "vector file corrupt", source: vector.ErrCorruptFile, want: ErrCorrupt},
		{name: "vector file unsupported version", source: vector.ErrUnsupportedVersion, want: ErrUnsupportedVersion},
		{name: "vector file limit exceeded", source: vector.ErrLimitExceeded, want: ErrLimitExceeded},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			cause := fmt.Errorf("segment 3: %w", test.source)
			err := withTestLock(t.TempDir(), createIfMissing, settings{}, func(*lockedDirectory) error {
				return cause
			})
			if !errors.Is(err, test.want) || !errors.Is(err, test.source) || err.Error() != cause.Error() {
				t.Fatalf("got %v, want %q matching %v and %v", err, cause, test.want, test.source)
			}
		})
	}
}

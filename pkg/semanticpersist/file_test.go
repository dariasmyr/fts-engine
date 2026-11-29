package semanticpersist

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

func TestReferencedFileOperations(t *testing.T) {
	t.Parallel()

	data := []byte("referenced payload")
	ref := generationformat.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}
	dir := t.TempDir()
	path := filepath.Join(dir, "data")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := readReferencedFile(path, ref, ref.Size)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(data) {
		t.Fatalf("data = %q, want %q", got, data)
	}
	if err := verifyReferencedFile(context.Background(), path, ref, ref.Size); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name  string
		path  string
		ref   generationformat.FileRef
		limit uint64
		want  error
	}{
		{name: "missing", path: filepath.Join(dir, "missing"), ref: ref, limit: ref.Size, want: ErrCorrupt},
		{name: "oversized reference", path: path, ref: ref, limit: ref.Size - 1, want: ErrLimitExceeded},
		{name: "wrong size", path: path, ref: generationformat.FileRef{Size: ref.Size + 1, SHA256: ref.SHA256}, limit: ref.Size + 1, want: ErrCorrupt},
		{name: "wrong hash", path: path, ref: generationformat.FileRef{Size: ref.Size, SHA256: sha256.Sum256([]byte("wrong"))}, limit: ref.Size, want: ErrCorrupt},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := verifyReferencedFile(context.Background(), tt.path, tt.ref, tt.limit); !errors.Is(err, tt.want) {
				t.Fatalf("verifyReferencedFile() error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestReferencedFileRejectsSymlinkAndCancellation(t *testing.T) {
	t.Parallel()

	data := []byte("referenced payload")
	ref := generationformat.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}
	dir := t.TempDir()
	path := filepath.Join(dir, "data")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	symlink := filepath.Join(dir, "link")
	if err := os.Symlink(path, symlink); err != nil {
		t.Fatal(err)
	}
	if err := verifyReferencedFile(context.Background(), symlink, ref, ref.Size); !errors.Is(err, ErrSymlink) {
		t.Fatalf("symlink error = %v, want ErrSymlink", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := verifyReferencedFile(ctx, path, ref, ref.Size); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled error = %v, want context.Canceled", err)
	}
}

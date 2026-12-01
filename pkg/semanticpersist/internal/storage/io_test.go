package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
)

func TestReferencedFileOperations(t *testing.T) {
	t.Parallel()

	data := []byte("referenced payload")
	ref := format.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}
	dir := t.TempDir()
	path := filepath.Join(dir, "data")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := readFile(path, ref, ref.Size, io.ReadAll)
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
		ref   format.FileRef
		limit uint64
		want  error
	}{
		{name: "missing", path: filepath.Join(dir, "missing"), ref: ref, limit: ref.Size, want: ErrCorrupt},
		{name: "oversized reference", path: path, ref: ref, limit: ref.Size - 1, want: ErrLimitExceeded},
		{name: "zero reference", path: path, ref: format.FileRef{}, limit: ref.Size, want: ErrLimitExceeded},
		{name: "overflow", path: path, ref: format.FileRef{Size: math.MaxUint64}, limit: math.MaxUint64, want: ErrLimitExceeded},
		{name: "wrong size", path: path, ref: format.FileRef{Size: ref.Size + 1, SHA256: ref.SHA256}, limit: ref.Size + 1, want: ErrCorrupt},
		{name: "wrong hash", path: path, ref: format.FileRef{Size: ref.Size, SHA256: sha256.Sum256([]byte("wrong"))}, limit: ref.Size, want: ErrCorrupt},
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
	ref := format.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}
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

func TestReadFileExposesTailAndClosesDescriptorOnDecodeError(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "data")
	if err := os.WriteFile(path, []byte{1, 2}, 0o600); err != nil {
		t.Fatal(err)
	}
	var owned *os.File
	decodeErr := errors.New("decode failed")
	_, err := readFile(path, format.FileRef{Size: 2}, 2, func(reader io.Reader) (struct{}, error) {
		owned = reader.(*io.LimitedReader).R.(*os.File)
		// Simulate growth after the open-time size checks.
		if err := os.WriteFile(path, []byte{1, 2, 3, 4}, 0o600); err != nil {
			t.Fatal(err)
		}
		var data [4]byte
		if n, err := io.ReadFull(reader, data[:]); n != 3 || !errors.Is(err, io.ErrUnexpectedEOF) || data[2] != 3 {
			t.Fatalf("read = %d, %v, %v; want two bytes plus one tail byte", n, data, err)
		}
		return struct{}{}, decodeErr
	})
	if !errors.Is(err, decodeErr) {
		t.Fatalf("readFile() error = %v, want decode error", err)
	}
	if _, err := owned.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("descriptor was not closed: %v", err)
	}
}

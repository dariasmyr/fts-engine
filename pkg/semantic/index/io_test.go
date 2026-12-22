package index

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
)

func TestReferencedFileOperations(t *testing.T) {
	t.Parallel()

	data := []byte("referenced payload")
	ref := binio.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}
	dir := t.TempDir()
	path := filepath.Join(dir, "data")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := readReferencedFile(path, ref, ref.Size, io.ReadAll)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(data) {
		t.Fatalf("data = %q, want %q", got, data)
	}
	tests := []struct {
		name  string
		path  string
		ref   binio.FileRef
		limit uint64
		want  error
	}{
		{name: "matching ref", path: path, ref: ref, limit: ref.Size},
		{name: "missing", path: filepath.Join(dir, "missing"), ref: ref, limit: ref.Size, want: ErrCorrupt},
		{name: "oversized reference", path: path, ref: ref, limit: ref.Size - 1, want: fsio.ErrLimitExceeded},
		{name: "zero reference", path: path, ref: binio.FileRef{}, limit: ref.Size, want: fsio.ErrLimitExceeded},
		{name: "overflow", path: path, ref: binio.FileRef{Size: math.MaxUint64}, limit: math.MaxUint64, want: fsio.ErrLimitExceeded},
		{name: "wrong size", path: path, ref: binio.FileRef{Size: ref.Size + 1, SHA256: ref.SHA256}, limit: ref.Size + 1, want: fsio.ErrSizeMismatch},
		{name: "wrong hash", path: path, ref: binio.FileRef{Size: ref.Size, SHA256: sha256.Sum256([]byte("wrong"))}, limit: ref.Size, want: fsio.ErrDigestMismatch},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for _, mode := range []segmentVerification{verifyOnly, verifyAndSync} {
				if err := verifyReferencedFile(t.Context(), tt.path, tt.ref, tt.limit, mode); !errors.Is(err, tt.want) {
					t.Fatalf("verifyReferencedFile(sync=%t) error = %v, want %v", mode, err, tt.want)
				}
			}
		})
	}
}

func TestReferencedFileRejectsSymlinkAndCancellation(t *testing.T) {
	t.Parallel()

	data := []byte("referenced payload")
	ref := binio.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}
	dir := t.TempDir()
	path := filepath.Join(dir, "data")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	symlink := filepath.Join(dir, "link")
	if err := os.Symlink(path, symlink); err != nil {
		t.Fatal(err)
	}
	if err := verifyReferencedFile(t.Context(), symlink, ref, ref.Size, verifyOnly); !errors.Is(err, fsio.ErrSymlink) {
		t.Fatalf("symlink error = %v, want ErrSymlink", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := verifyReferencedFile(ctx, path, ref, ref.Size, verifyOnly); !errors.Is(err, context.Canceled) {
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
	_, err := readReferencedFile(path, binio.FileRef{Size: 2}, 2, func(reader io.Reader) (struct{}, error) {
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
		t.Fatalf("readReferencedFile() error = %v, want decode error", err)
	}
	if _, err := owned.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("descriptor was not closed: %v", err)
	}
}

func TestWriteFileReturnsReferenceOnlyOnSuccess(t *testing.T) {
	t.Parallel()

	data := []byte("encoded payload")
	ref := binio.FileRef{Size: uint64(len(data)), SHA256: sha256.Sum256(data)}
	tests := []struct {
		name       string
		encodeErr  error
		closeEarly bool
		wantErr    error
		wantRef    binio.FileRef
	}{
		{name: "success", wantRef: ref},
		{name: "encode failure", encodeErr: record.ErrLimitExceeded, wantErr: record.ErrLimitExceeded},
		{name: "sync failure", closeEarly: true, wantErr: os.ErrClosed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "data")
			got, err := storage.WriteFile(path, func(writer io.Writer) (binio.FileRef, error) {
				if err := binio.WriteAll(writer, data); err != nil {
					t.Fatal(err)
				}
				if tt.closeEarly {
					// Encoding succeeds, but syncing the closed file must fail.
					if err := writer.(*os.File).Close(); err != nil {
						t.Fatal(err)
					}
				}
				return ref, tt.encodeErr
			})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("storage.WriteFile() error = %v, want %v", err, tt.wantErr)
			}
			if got != tt.wantRef {
				t.Errorf("storage.WriteFile() ref = %+v, want %+v", got, tt.wantRef)
			}
			// The surrounding temporary directory, including failed files, is caller-owned.
			written, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if string(written) != string(data) {
				t.Errorf("file contents = %q, want %q", written, data)
			}
		})
	}
}

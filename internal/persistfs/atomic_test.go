package persistfs

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWriteTempFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path, err := WriteTempFile(dir, ".tmp-*", TempFileOptions{
		Sync: true, BufferSize: 8, FlushThreshold: 4,
	}, func(writer io.Writer) error {
		if _, err := io.WriteString(writer, "payl"); err != nil {
			return err
		}
		_, err := io.WriteString(writer, "oad") // Left pending for the final flush.
		return err
	})
	if err != nil {
		t.Fatalf("WriteTempFile() error = %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if string(data) != "payload" {
		t.Fatalf("temporary data = %q, want payload", data)
	}
}

func TestWriteTempFileFailureCleanup(t *testing.T) {
	t.Parallel()

	encodeErr := errors.New("encode failed")
	tests := []struct {
		step      string
		sync      bool
		encodeErr error
		wantErr   error
	}{
		{step: "write", sync: true, encodeErr: encodeErr, wantErr: encodeErr},
		{step: "sync", sync: true, wantErr: os.ErrClosed},
		{step: "close", wantErr: os.ErrClosed},
	}
	for _, tt := range tests {
		t.Run(tt.step, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			const unowned = ".tmp-unowned"
			if err := os.WriteFile(filepath.Join(dir, unowned), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			path, err := WriteTempFile(dir, ".tmp-*", TempFileOptions{Sync: tt.sync}, func(writer io.Writer) error {
				// Pre-close the file to make any subsequent sync and close fail.
				if err := writer.(*os.File).Close(); err != nil {
					t.Fatal(err)
				}
				return tt.encodeErr
			})
			if !errors.Is(err, tt.wantErr) || !strings.HasPrefix(err.Error(), "persistfs: "+tt.step+" temp file:") {
				t.Fatalf("WriteTempFile() error = %v, want %s error wrapping %v", err, tt.step, tt.wantErr)
			}
			if path != "" {
				t.Errorf("WriteTempFile() path = %q on failure, want empty path", path)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Name() != unowned {
				t.Fatalf("directory entries after failure = %v, want only %q", entries, unowned)
			}
		})
	}
}

func TestWriteAndClosePrioritizesFlushFailure(t *testing.T) {
	t.Parallel()

	file, err := os.CreateTemp(t.TempDir(), ".tmp-*")
	if err != nil {
		t.Fatal(err)
	}
	step, err := writeAndClose(file, TempFileOptions{Sync: true, BufferSize: 16}, func(writer io.Writer) error {
		if _, err := io.WriteString(writer, "buffered"); err != nil {
			t.Fatal(err)
		}
		// The pending bytes cannot be flushed; sync and close would fail too.
		return file.Close()
	})
	var pathErr *os.PathError
	if step != "flush" || !errors.Is(err, os.ErrClosed) || !errors.As(err, &pathErr) || pathErr.Op != "write" {
		t.Fatalf("writeAndClose() = %q, %v; want flush error from writing to a closed file", step, err)
	}
}

func TestReadRegularFileLimit(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "data")
	if err := os.WriteFile(path, []byte("payload"), 0o600); err != nil {
		t.Fatalf("WriteFile() error = %v", err)
	}
	if _, err := ReadRegularFile(path, 3); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("ReadRegularFile() error = %v, want %v", err, ErrLimitExceeded)
	}
}

package persistfs

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWriteExclusiveFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "data")
	if err := WriteExclusiveFile(path, 0o600, func(writer io.Writer) error {
		_, err := writer.Write([]byte("payload"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "payload" {
		t.Fatalf("data = %q, want payload", data)
	}
	if err := WriteExclusiveFile(path, 0o600, func(io.Writer) error { return nil }); !errors.Is(err, os.ErrExist) {
		t.Fatalf("second WriteExclusiveFile() error = %v, want os.ErrExist", err)
	}
}

func TestWriteExclusiveFileReturnsWriteError(t *testing.T) {
	t.Parallel()

	want := errors.New("write failed")
	path := filepath.Join(t.TempDir(), "data")
	err := WriteExclusiveFile(path, 0o600, func(io.Writer) error { return want })
	if !errors.Is(err, want) {
		t.Fatalf("WriteExclusiveFile() error = %v, want %v", err, want)
	}
	if err := os.Remove(path); err != nil {
		t.Fatalf("remove closed failed file: %v", err)
	}
}

func TestWriteExclusiveFileRejectsNilCallback(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "data")
	if err := WriteExclusiveFile(path, 0o600, nil); !errors.Is(err, os.ErrInvalid) {
		t.Fatalf("WriteExclusiveFile() error = %v, want os.ErrInvalid", err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("path error = %v, want os.ErrNotExist", err)
	}
}

func TestWriteExclusiveFilePrioritizesSyncFailure(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "data")
	err := WriteExclusiveFile(path, 0o600, func(writer io.Writer) error {
		file, ok := writer.(*os.File)
		if !ok {
			t.Fatalf("writer type = %T, want *os.File", writer)
		}
		return file.Close()
	})
	if err == nil || !strings.Contains(err.Error(), "sync") {
		t.Fatalf("WriteExclusiveFile() error = %v, want sync failure before close failure", err)
	}
}

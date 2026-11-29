package storage

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

func TestWithStorageOperationPreparesValidatesAndReleases(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "store")
	result, err := WithOperationResult(root, Prepare, func(operation *Operation) (int, error) {
		if !operation.rootCreated {
			t.Fatal("rootCreated = false on first prepare")
		}
		if err := operation.Layout.Validate(); err != nil {
			t.Fatalf("prepared layout validation: %v", err)
		}
		return 42, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if result != 42 {
		t.Fatalf("result = %d, want 42", result)
	}

	callbackErr := errors.New("callback failed")
	err = WithOperation(root, Existing, func(operation *Operation) error {
		if operation.rootCreated {
			t.Fatal("rootCreated = true for existing layout")
		}
		return callbackErr
	})
	if !errors.Is(err, callbackErr) {
		t.Fatalf("operation error = %v, want callback error", err)
	}

	if err := WithOperation(root, Existing, func(*Operation) error { return nil }); err != nil {
		t.Fatalf("operation after callback error: %v", err)
	}
}

func TestWithStorageOperationRejectsLockedStore(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "store")
	if err := WithOperation(root, Prepare, func(*Operation) error { return nil }); err != nil {
		t.Fatal(err)
	}
	lock, err := AcquireOperationLock(storagefiles.NewLayout(root).Lock)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	err = WithOperation(root, Existing, func(*Operation) error {
		t.Fatal("callback ran while store was locked")
		return nil
	})
	if !errors.Is(err, ErrLocked) {
		t.Fatalf("operation error = %v, want ErrLocked", err)
	}
}

func TestWithStorageOperationRejectsInvalidSetup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		root string
		mode LayoutMode
		run  func(*Operation) error
	}{
		{name: "empty root", mode: Prepare, run: func(*Operation) error { return nil }},
		{name: "nil callback", root: t.TempDir(), mode: Prepare},
		{name: "invalid mode", root: t.TempDir(), mode: LayoutMode(255), run: func(*Operation) error { return nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := WithOperation(tt.root, tt.mode, tt.run); !errors.Is(err, storagefiles.ErrCorrupt) {
				t.Fatalf("operation error = %v, want storagefiles.ErrCorrupt", err)
			}
		})
	}
}

func TestStorageOperationMapsCloseErrorAfterStoragePublish(t *testing.T) {
	t.Parallel()

	closeErr := errors.New("close failed")
	operation := &Operation{}
	if err := operation.mapCloseError(closeErr); !errors.Is(err, closeErr) {
		t.Fatalf("close error before publish = %v, want original error", err)
	}
	operation.MarkPublished()
	if err := operation.mapCloseError(closeErr); !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("close error after publish = %v, want ErrIndeterminate", err)
	}
}

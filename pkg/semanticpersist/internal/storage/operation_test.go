package storage

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

func TestWithStorageOperationPreparesValidatesAndReleases(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "store")
	settings, err := NewSettings(Limits{MaxVectors: 123})
	if err != nil {
		t.Fatal(err)
	}
	result, err := WithOperationResult(root, Prepare, settings, func(operation *Operation) (int, error) {
		if !operation.rootCreated {
			t.Fatal("rootCreated = false on first prepare")
		}
		if err := operation.layout.Validate(); err != nil {
			t.Fatalf("prepared layout validation: %v", err)
		}
		if got := operation.settings.Limits; got != settings.Limits {
			t.Fatalf("operation limits = %+v, want %+v", got, settings.Limits)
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
	err = WithOperation(root, Existing, settings, func(operation *Operation) error {
		if operation.rootCreated {
			t.Fatal("rootCreated = true for existing layout")
		}
		return callbackErr
	})
	if !errors.Is(err, callbackErr) {
		t.Fatalf("operation error = %v, want callback error", err)
	}

	if err := WithOperation(root, Existing, settings, func(*Operation) error { return nil }); err != nil {
		t.Fatalf("operation after callback error: %v", err)
	}
}

func TestWithStorageOperationRejectsLockedStore(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "store")
	settings, err := NewSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if err := WithOperation(root, Prepare, settings, func(*Operation) error { return nil }); err != nil {
		t.Fatal(err)
	}
	lock, err := AcquireOperationLock(NewLayout(root).Lock)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	err = WithOperation(root, Existing, settings, func(*Operation) error {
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
			if err := WithOperation(tt.root, tt.mode, Settings{}, tt.run); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("operation error = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestStorageOperationMapsCloseErrorAfterStoragePublish(t *testing.T) {
	t.Parallel()

	closeErr := errors.New("close failed")
	operation := &Operation{}
	if err := operation.mapCloseError(nil, closeErr); !errors.Is(err, closeErr) {
		t.Fatalf("close error before publish = %v, want original error", err)
	}
	operation.publishedToStorage = true
	if err := operation.mapCloseError(nil, closeErr); !errors.Is(err, ErrIndeterminate) {
		t.Fatalf("close error after publish = %v, want ErrIndeterminate", err)
	}
	if err := operation.mapCloseError(nil, nil); err != nil {
		t.Fatalf("successful close after publish = %v, want nil", err)
	}
	if err := operation.mapCloseError(indeterminateError(errors.New("sync failed")), closeErr); err != closeErr {
		t.Fatalf("close error when publish is already indeterminate = %v, want original error", err)
	}
}

func TestReplaceCurrentDoesNotRunSaveCheckpoints(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	settings, err := NewSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	fail := func(step Checkpoint) error {
		t.Fatalf("recovery ran save checkpoint %q", step)
		return nil
	}
	settings.Checkpoints = NewCheckpoints(fail, fail)
	head := generationformat.Head{GenerationID: 1, ManifestHash: [32]byte{1}}
	err = WithOperation(filepath.Join(t.TempDir(), "store"), Prepare, settings, func(op *Operation) error {
		if err := op.ReplaceCurrent(ctx, head); err != nil {
			return err
		}
		if !op.publishedToStorage {
			t.Fatal("successful replace did not mark the operation as published")
		}
		got, err := op.ReadCurrentHead(ctx)
		if err == nil && got != head {
			t.Fatalf("CURRENT head = %+v, want %+v", got, head)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

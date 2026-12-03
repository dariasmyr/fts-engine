package persistence

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/generationcodec"
)

func newCheckpoints(before, after func(checkpoint) error) checkpoints {
	return checkpoints{beforeStep: before, afterStep: after}
}

func TestWithStorageOperationPreparesValidatesAndReleases(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "store")
	settings, err := newSettings(Limits{MaxVectors: 123})
	if err != nil {
		t.Fatal(err)
	}
	result, err := withOperationResult(root, prepareLayout, settings, func(operation *operation) (int, error) {
		if !operation.rootCreated {
			t.Fatal("rootCreated = false on first prepare")
		}
		if err := operation.layout.validate(); err != nil {
			t.Fatalf("prepared layout validation: %v", err)
		}
		if got := operation.settings.limits; got != settings.limits {
			t.Fatalf("operation limits = %+v, want %+v", got, settings.limits)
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
	err = withOperation(root, existing, settings, func(operation *operation) error {
		if operation.rootCreated {
			t.Fatal("rootCreated = true for existing layout")
		}
		return callbackErr
	})
	if !errors.Is(err, callbackErr) {
		t.Fatalf("operation error = %v, want callback error", err)
	}

	if err := withOperation(root, existing, settings, func(*operation) error { return nil }); err != nil {
		t.Fatalf("operation after callback error: %v", err)
	}
}

func TestWithStorageOperationRejectsLockedStore(t *testing.T) {
	t.Parallel()

	root := filepath.Join(t.TempDir(), "store")
	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	if err := withOperation(root, prepareLayout, settings, func(*operation) error { return nil }); err != nil {
		t.Fatal(err)
	}
	lock, err := acquireOperationLock(newLayout(root).lock)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	err = withOperation(root, existing, settings, func(*operation) error {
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
		mode layoutMode
		run  func(*operation) error
	}{
		{name: "empty root", mode: prepareLayout, run: func(*operation) error { return nil }},
		{name: "nil callback", root: t.TempDir(), mode: prepareLayout},
		{name: "invalid mode", root: t.TempDir(), mode: layoutMode(255), run: func(*operation) error { return nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := withOperation(tt.root, tt.mode, settings{}, tt.run); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("operation error = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestStorageOperationMapsCloseErrorAfterStoragePublish(t *testing.T) {
	t.Parallel()

	closeErr := errors.New("close failed")
	operation := &operation{}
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
	settings, err := newSettings(Limits{})
	if err != nil {
		t.Fatal(err)
	}
	fail := func(step checkpoint) error {
		t.Fatalf("recovery ran save checkpoint %q", step)
		return nil
	}
	settings.checkpoints = newCheckpoints(fail, fail)
	head := generationcodec.Head{GenerationID: 1, ManifestHash: [32]byte{1}}
	err = withOperation(filepath.Join(t.TempDir(), "store"), prepareLayout, settings, func(op *operation) error {
		if err := op.replaceCurrent(ctx, head); err != nil {
			return err
		}
		if !op.publishedToStorage {
			t.Fatal("successful replace did not mark the operation as published")
		}
		got, err := op.readCurrentHead(ctx)
		if err == nil && got != head {
			t.Fatalf("CURRENT head = %+v, want %+v", got, head)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

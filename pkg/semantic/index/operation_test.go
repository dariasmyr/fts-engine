package index

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/currentcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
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
	result, err := withLockedDirectory(root, createIfMissing, settings, func(operation *lockedDirectory) (int, error) {
		if !operation.rootCreated {
			t.Fatal("rootCreated = false on first prepare")
		}
		if err := operation.layout.Validate(); err != nil {
			t.Fatalf("prepared layout validation: %v", err)
		}
		if got := operation.limits; got != settings.limits {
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
	err = withTestLock(root, requireExisting, settings, func(operation *lockedDirectory) error {
		if operation.rootCreated {
			t.Fatal("rootCreated = true for existing layout")
		}
		return callbackErr
	})
	if !errors.Is(err, callbackErr) {
		t.Fatalf("operation error = %v, want callback error", err)
	}

	if err := withTestLock(root, requireExisting, settings, func(*lockedDirectory) error { return nil }); err != nil {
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
	if err := withTestLock(root, createIfMissing, settings, func(*lockedDirectory) error { return nil }); err != nil {
		t.Fatal(err)
	}
	lock, err := acquireStoreLock(storage.NewLayout(root))
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	err = withTestLock(root, requireExisting, settings, func(*lockedDirectory) error {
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
		run  func(*lockedDirectory) error
	}{
		{name: "empty root", mode: createIfMissing, run: func(*lockedDirectory) error { return nil }},
		{name: "nil callback", root: t.TempDir(), mode: createIfMissing},
		{name: "invalid mode", root: t.TempDir(), mode: layoutMode(255), run: func(*lockedDirectory) error { return nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := withTestLock(tt.root, tt.mode, settings{}, tt.run); !errors.Is(err, ErrInternalState) || errors.Is(err, ErrCorrupt) {
				t.Fatalf("operation error = %v, want invalid internal setup, not corrupt storage", err)
			}
		})
	}
}

func withTestLock(dst string, mode layoutMode, cfg settings, run func(*lockedDirectory) error) error {
	var callback func(*lockedDirectory) (struct{}, error)
	if run != nil {
		callback = func(op *lockedDirectory) (struct{}, error) { return struct{}{}, run(op) }
	}
	_, err := withLockedDirectory(dst, mode, cfg, callback)
	return err
}

type failingLock struct{ err error }

func (l failingLock) Close() error { return l.err }

func TestReleasePreservesCloseErrorAndPublicationStatus(t *testing.T) {
	closeErr := errors.New("close failed")
	op := &lockedDirectory{}
	if err := op.release(failingLock{closeErr}, nil); !errors.Is(err, closeErr) || errors.Is(err, ErrIndeterminate) {
		t.Fatal(err)
	}
	op.currentReplaced = true
	if err := op.release(failingLock{closeErr}, nil); !errors.Is(err, ErrIndeterminate) {
		t.Fatal(err)
	}
	if err := op.release(failingLock{}, nil); err != nil {
		t.Fatal(err)
	}
	syncErr := errors.New("sync failed")
	err := op.release(failingLock{closeErr}, syncErr)
	if !errors.Is(err, ErrIndeterminate) || errors.Is(err, syncErr) || errors.Is(err, closeErr) ||
		!strings.Contains(err.Error(), syncErr.Error()) || !strings.Contains(err.Error(), closeErr.Error()) {
		t.Fatalf("after publication: %v", err)
	}
	op.currentReplaced = false
	err = op.release(failingLock{closeErr}, syncErr)
	if errors.Is(err, ErrIndeterminate) || !errors.Is(err, syncErr) || !errors.Is(err, closeErr) {
		t.Fatalf("before publication: %v", err)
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
	head := currentcodec.Current{GenerationID: 1, ManifestHash: [32]byte{1}}
	err = withTestLock(filepath.Join(t.TempDir(), "store"), createIfMissing, settings, func(op *lockedDirectory) error {
		op.checkpoints = newCheckpoints(fail, fail)
		defer func() { op.checkpoints = checkpoints{} }()
		if err := op.replaceCurrent(ctx, head); err != nil {
			return err
		}
		if !op.currentReplaced {
			t.Fatal("successful replace did not mark the operation as published")
		}
		got, err := readCurrent(ctx, op.layout, op.limits)
		if err == nil && got != head {
			t.Fatalf("CURRENT head = %+v, want %+v", got, head)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

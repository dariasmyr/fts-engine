package storage

import (
	"errors"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
)

type LayoutMode uint8

const (
	Existing LayoutMode = iota
	Prepare
)

// Operation owns the layout and settings for one locked filesystem operation.
// It is valid only for the duration of the WithOperation callback.
type Operation struct {
	layout             Layout
	settings           Settings
	rootCreated        bool
	publishedToStorage bool
}

func (o *Operation) mapCloseError(operationErr, closeErr error) error {
	// A failed publish after replace already carries ErrIndeterminate. Preserve
	// any separate close error in the joined chain, as before.
	if closeErr != nil && o.publishedToStorage && !errors.Is(operationErr, ErrIndeterminate) {
		return indeterminateError(closeErr)
	}
	return closeErr
}

func WithOperation(
	root string,
	mode LayoutMode,
	settings Settings,
	run func(*Operation) error,
) error {
	if run == nil {
		return ErrCorrupt
	}
	_, err := WithOperationResult(root, mode, settings, func(operation *Operation) (struct{}, error) {
		return struct{}{}, run(operation)
	})
	return err
}

// WithOperationResult runs a callback with a verified layout and exclusive lock.
// Settings must already be normalized so callers can validate before file I/O.
func WithOperationResult[T any](
	root string,
	mode LayoutMode,
	settings Settings,
	run func(*Operation) (T, error),
) (result T, err error) {
	if root == "" || run == nil {
		return result, ErrCorrupt
	}

	l := NewLayout(root)
	rootCreated := false
	switch mode {
	case Existing:
		err = l.Validate()
	case Prepare:
		rootCreated, err = l.Prepare()
	default:
		err = ErrCorrupt
	}
	if err != nil {
		return result, err
	}

	lock, err := AcquireOperationLock(l.Lock)
	if err != nil {
		return result, err
	}
	operation := &Operation{layout: l, settings: settings, rootCreated: rootCreated}
	defer func() {
		err = errors.Join(err, operation.mapCloseError(err, lock.Close()))
	}()

	if err := l.Validate(); err != nil {
		return result, err
	}
	return run(operation)
}

func (o *Operation) SyncLayout() error {
	l := o.layout
	for _, path := range []string{l.Segments, l.Objects, l.Generations, l.Root} {
		if err := persistfs.SyncDirectory(path); err != nil {
			return err
		}
	}
	if o.rootCreated {
		if err := persistfs.SyncDirectory(filepath.Dir(l.Root)); err != nil {
			return err
		}
	}
	return nil
}

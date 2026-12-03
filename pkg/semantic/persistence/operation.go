package persistence

import (
	"errors"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

type layoutMode uint8

const (
	existing layoutMode = iota
	prepareLayout
)

// operation owns the layout and settings for one locked filesystem operation.
// It is valid only for the duration of the withOperation callback.
type operation struct {
	loading            *generationProof
	layout             layout
	settings           settings
	rootCreated        bool
	publishedToStorage bool
}

func (o *operation) mapCloseError(operationErr, closeErr error) error {
	// A failed publish after replace already carries ErrIndeterminate. Preserve
	// any separate close error in the joined chain, as before.
	if closeErr != nil && o.publishedToStorage && !errors.Is(operationErr, ErrIndeterminate) {
		return indeterminateError(closeErr)
	}
	return closeErr
}

func withOperation(
	root string,
	mode layoutMode,
	settings settings,
	run func(*operation) error,
) error {
	if run == nil {
		return ErrCorrupt
	}
	_, err := withOperationResult(root, mode, settings, func(operation *operation) (struct{}, error) {
		return struct{}{}, run(operation)
	})
	return err
}

// withOperationResult runs a callback with a verified layout and exclusive lock.
// settings must already be normalized so callers can validate before file I/O.
func withOperationResult[T any](
	root string,
	mode layoutMode,
	settings settings,
	run func(*operation) (T, error),
) (result T, err error) {
	if root == "" || run == nil {
		return result, ErrCorrupt
	}

	l := newLayout(root)
	rootCreated := false
	switch mode {
	case existing:
		err = l.validate()
	case prepareLayout:
		rootCreated, err = l.prepareLayout()
	default:
		err = ErrCorrupt
	}
	if err != nil {
		return result, err
	}

	lock, err := acquireOperationLock(l.lock)
	if err != nil {
		return result, err
	}
	operation := &operation{layout: l, settings: settings, rootCreated: rootCreated}
	defer func() {
		err = errors.Join(err, operation.mapCloseError(err, lock.Close()))
	}()

	if err := l.validate(); err != nil {
		return result, err
	}
	return run(operation)
}

func (o *operation) syncLayout() error {
	l := o.layout
	for _, path := range []string{l.segments, l.objects, l.generations, l.root} {
		if err := fsio.SyncDirectory(path); err != nil {
			return err
		}
	}
	if o.rootCreated {
		if err := fsio.SyncDirectory(filepath.Dir(l.root)); err != nil {
			return err
		}
	}
	return nil
}

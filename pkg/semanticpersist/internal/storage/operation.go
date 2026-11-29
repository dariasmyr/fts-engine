package storage

import (
	"errors"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

type LayoutMode uint8

const (
	Existing LayoutMode = iota
	Prepare
)

type Operation struct {
	Layout             storagefiles.Layout
	rootCreated        bool
	publishedToStorage bool
}

func (o *Operation) MarkPublished() { o.publishedToStorage = true }

func (o *Operation) mapCloseError(err error) error {
	if o.publishedToStorage {
		return indeterminateError(err)
	}
	return err
}

func WithOperation(
	root string,
	mode LayoutMode,
	run func(*Operation) error,
) error {
	if root == "" || run == nil {
		return storagefiles.ErrCorrupt
	}
	_, err := WithOperationResult(root, mode, func(operation *Operation) (struct{}, error) {
		return struct{}{}, run(operation)
	})
	return err
}

func WithOperationResult[T any](
	root string,
	mode LayoutMode,
	run func(*Operation) (T, error),
) (result T, err error) {
	if root == "" || run == nil {
		return result, storagefiles.ErrCorrupt
	}

	l := storagefiles.NewLayout(root)
	rootCreated := false
	switch mode {
	case Existing:
		err = l.Validate()
	case Prepare:
		rootCreated, err = l.Prepare()
	default:
		err = storagefiles.ErrCorrupt
	}
	if err != nil {
		return result, err
	}

	lock, err := AcquireOperationLock(l.Lock)
	if err != nil {
		return result, err
	}
	operation := &Operation{Layout: l, rootCreated: rootCreated}
	defer func() {
		err = errors.Join(err, operation.mapCloseError(lock.Close()))
	}()

	if err := l.Validate(); err != nil {
		return result, err
	}
	return run(operation)
}

func (o *Operation) SyncLayout() error {
	l := o.Layout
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

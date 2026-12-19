package index

import (
	"context"
	"errors"
	"io"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
)

type layoutMode uint8

const (
	requireExisting layoutMode = iota
	createIfMissing
)

// lockedDirectory provides access to the persistence directory while its exclusive lock is held.
type lockedDirectory struct {
	limits          Limits
	layout          storage.Layout
	checkpoints     checkpoints
	rootCreated     bool
	currentReplaced bool // Set after renaming CURRENT, before syncing the directory.
}

// withLockedDirectory runs a callback with a verified layout and exclusive lock.
// settings must already be normalized so callers can validate before file I/O.
func withLockedDirectory[T any](
	dst string,
	mode layoutMode,
	settings settings,
	run func(*lockedDirectory) (T, error),
) (result T, err error) {
	if dst == "" || run == nil {
		return result, ErrCorrupt
	}

	l := storage.NewLayout(dst)
	rootCreated := false
	switch mode {
	case requireExisting:
		err = l.Validate()
	case createIfMissing:
		rootCreated, err = l.Prepare()
	default:
		err = ErrCorrupt
	}
	if err != nil {
		return result, mapPersistFSError(err)
	}

	lock, err := l.AcquireLock()
	if err != nil {
		return result, mapPersistFSError(err)
	}
	operation := &lockedDirectory{layout: l, limits: settings.limits, checkpoints: settings.checkpoints, rootCreated: rootCreated}
	defer func() {
		err = operation.release(lock, err)
	}()

	if err := l.Validate(); err != nil {
		return result, mapPersistFSError(err)
	}
	return run(operation)
}

func (o *lockedDirectory) release(lock io.Closer, operationErr error) error {
	closeErr := lock.Close()
	if closeErr == nil {
		closeErr = o.checkpoints.after(checkpointCloseLock)
	}
	if closeErr != nil && o.currentReplaced && !errors.Is(operationErr, ErrIndeterminate) {
		closeErr = indeterminateError(closeErr)
	}
	return errors.Join(operationErr, closeErr)
}

func (d *lockedDirectory) syncLayout(ctx context.Context) error {
	l := d.layout
	if err := l.SyncDirectories(); err != nil {
		return err
	}
	// A previous attempt may have created root but failed to sync its parent.
	if err := d.checkpoints.before(ctx, checkpointSyncParent); err != nil {
		return err
	}
	return fsio.SyncDirectory(filepath.Dir(filepath.Clean(l.Root)))
}

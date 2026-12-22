package index

import (
	"context"
	"errors"
	"fmt"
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

// The store requires nonblocking exclusive locks on a supported platform.
func acquireStoreLock(layout storage.Layout) (*fsio.FileLock, error) {
	if !fsio.SupportsStoreLock {
		return nil, ErrLockUnsupported
	}
	lock, acquired, err := fsio.AcquireFileLock(layout.Lock, fsio.LockOptions{
		NonBlocking: true, Create: true, RejectSymlink: true,
	})
	if err != nil {
		return nil, err
	}
	if !acquired {
		return nil, ErrLocked
	}
	return lock, nil
}

// withLockedDirectory runs a callback with a verified layout and exclusive lock.
// settings must already be normalized so callers can validate before file I/O.
func withLockedDirectory[T any](
	dst string,
	mode layoutMode,
	settings settings,
	run func(*lockedDirectory) (T, error),
) (result T, err error) {
	// Classify once, after release has determined the publication outcome.
	defer func() {
		err = classifyStorageError(err)
	}()
	if dst == "" || run == nil {
		return result, ErrInternalState
	}

	l := storage.NewLayout(dst)
	rootCreated := false
	switch mode {
	case requireExisting:
		err = l.Validate()
	case createIfMissing:
		rootCreated, err = l.Prepare()
	default:
		err = ErrInternalState
	}
	if err != nil {
		return result, err
	}

	lock, err := acquireStoreLock(l)
	if err != nil {
		return result, err
	}
	operation := &lockedDirectory{layout: l, limits: settings.limits, checkpoints: settings.checkpoints, rootCreated: rootCreated}
	defer func() {
		err = operation.release(lock, err)
	}()

	if err := l.Validate(); err != nil {
		return result, err
	}
	return run(operation)
}

func (o *lockedDirectory) release(lock io.Closer, operationErr error) error {
	closeErr := lock.Close()
	if closeErr == nil {
		closeErr = o.checkpoints.after(checkpointCloseLock)
	}
	if closeErr != nil {
		closeErr = fmt.Errorf("release storage lock: %w", closeErr)
		operationErr = errors.Join(operationErr, closeErr)
	}
	// After the rename even a lock close failure requires reopening. Keep the
	// causes in the message, but don't expose them as retryable errors.
	if o.currentReplaced && operationErr != nil {
		return fmt.Errorf("%w: %v", ErrIndeterminate, operationErr)
	}
	return operationErr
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

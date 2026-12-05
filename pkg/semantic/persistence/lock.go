package persistence

import (
	"errors"
	"io"
	"runtime"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

type layoutMode uint8

const (
	requireExisting layoutMode = iota
	createIfMissing
)

// lockedDirectory provides access to the persistence directory while its exclusive lock is held.
type lockedDirectory struct {
	limits          Limits
	layout          layout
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

	l := newLayout(dst)
	rootCreated := false
	switch mode {
	case requireExisting:
		err = l.validate()
	case createIfMissing:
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
	operation := &lockedDirectory{layout: l, limits: settings.limits, checkpoints: settings.checkpoints, rootCreated: rootCreated}
	defer func() {
		err = operation.release(lock, err)
	}()

	if err := l.validate(); err != nil {
		return result, err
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

func acquireOperationLock(path string) (*fsio.FileLock, error) {
	// Keep the former linux || darwin || freebsd build constraints, including Go's Linux and Darwin targets Android and iOS.
	switch runtime.GOOS {
	case "linux", "android", "darwin", "ios", "freebsd":
	default:
		return nil, ErrLockUnsupported
	}
	lock, acquired, err := fsio.AcquireFileLock(path, fsio.LockOptions{
		NonBlocking: true, Create: true, RejectSymlink: true,
	})
	if errors.Is(err, fsio.ErrSymlink) {
		return nil, ErrSymlink
	}
	if err != nil {
		return nil, err
	}
	if !acquired {
		return nil, ErrLocked
	}
	return lock, nil
}

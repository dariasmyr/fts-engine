//go:build linux || darwin || freebsd

package persistence

import (
	"errors"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

type operationLock = fsio.FileLock

func acquireOperationLock(path string) (*operationLock, error) {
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

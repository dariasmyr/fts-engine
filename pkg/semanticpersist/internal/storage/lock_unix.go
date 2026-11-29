//go:build linux || darwin || freebsd

package storage

import (
	"errors"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

type OperationLock = persistfs.FileLock

func AcquireOperationLock(path string) (*OperationLock, error) {
	lock, acquired, err := persistfs.AcquireFileLock(path, persistfs.LockOptions{
		NonBlocking: true, Create: true, RejectSymlink: true,
	})
	if errors.Is(err, persistfs.ErrSymlink) {
		return nil, storagefiles.ErrSymlink
	}
	if err != nil {
		return nil, err
	}
	if !acquired {
		return nil, ErrLocked
	}
	return lock, nil
}

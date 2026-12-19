package storage

import (
	"errors"
	"runtime"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

var (
	ErrLocked          = errors.New("storage: lock already held")
	ErrLockUnsupported = errors.New("storage: locking unsupported")
)

// AcquireLock takes the nonblocking exclusive lock for one store operation.
func (l Layout) AcquireLock() (*fsio.FileLock, error) {
	// Keep the former linux || darwin || freebsd build constraints, including Go's Linux and Darwin targets Android and iOS.
	switch runtime.GOOS {
	case "linux", "android", "darwin", "ios", "freebsd":
	default:
		return nil, ErrLockUnsupported
	}
	lock, acquired, err := fsio.AcquireFileLock(l.lock, fsio.LockOptions{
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

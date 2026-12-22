package fsio

import (
	"errors"
	"os"
	"runtime"
)

// SupportsStoreLock reports whether the platform is supported for exclusive,
// nonblocking store locks with symlink rejection. AcquireFileLock also serves
// callers with weaker requirements on other platforms.
const SupportsStoreLock = runtime.GOOS == "linux" || runtime.GOOS == "android" ||
	runtime.GOOS == "darwin" || runtime.GOOS == "ios" || runtime.GOOS == "freebsd"

type LockOptions struct {
	Shared        bool
	NonBlocking   bool
	Create        bool
	RejectSymlink bool
}

func openPortableLockFile(path string, options LockOptions) (*os.File, error) {
	if options.Shared {
		file, err := os.Open(path)
		if !errors.Is(err, os.ErrNotExist) || !options.Create {
			return file, err
		}
	}
	flags := os.O_RDWR
	if options.Create {
		flags |= os.O_CREATE
	}
	return os.OpenFile(path, flags, 0o600)
}

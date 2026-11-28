package ftspersist

import "github.com/dariasmyr/fts-engine/v2/internal/persistfs"

func acquireFileLock(path string, shared, nonblocking bool) (*persistfs.FileLock, bool, error) {
	return persistfs.AcquireFileLock(path, persistfs.LockOptions{
		Shared: shared, NonBlocking: nonblocking, Create: true,
	})
}

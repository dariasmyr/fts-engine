//go:build !linux && !darwin && !freebsd

package persistence

type operationLock struct{}

func acquireOperationLock(string) (*operationLock, error) { return nil, ErrLockUnsupported }

func (*operationLock) Close() error { return nil }

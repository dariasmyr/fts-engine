package storage

import (
	"errors"
	"fmt"
)

var (
	ErrCurrentMissing = errors.New("semanticpersist: CURRENT is missing")
	ErrIndeterminate  = errors.New("semanticpersist: save outcome is indeterminate")

	ErrLocked          = errors.New("semanticpersist: persistence operation is locked")
	ErrLockUnsupported = errors.New("semanticpersist: operation locking is unsupported on this platform")
)

func indeterminateError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrIndeterminate, err)
}

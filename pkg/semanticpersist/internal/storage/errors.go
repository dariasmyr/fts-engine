package storage

import (
	"errors"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
)

var (
	ErrCorrupt             = files.ErrCorrupt
	ErrUnsupportedVersion  = files.ErrUnsupportedVersion
	ErrLimitExceeded       = files.ErrLimitExceeded
	ErrCurrentMissing      = errors.New("semanticpersist: CURRENT is missing")
	ErrPathEscape          = files.ErrPathEscape
	ErrGenerationExists    = files.ErrGenerationExists
	ErrGenerationExhausted = files.ErrGenerationExhausted
	ErrIndeterminate       = errors.New("semanticpersist: save outcome is indeterminate")

	ErrLocked          = errors.New("semanticpersist: persistence operation is locked")
	ErrLockUnsupported = errors.New("semanticpersist: operation locking is unsupported on this platform")
	ErrSymlink         = files.ErrSymlink
)

func indeterminateError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrIndeterminate, err)
}

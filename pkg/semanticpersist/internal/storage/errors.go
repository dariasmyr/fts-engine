package storage

import (
	"errors"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/recordcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

// MapDomainError classifies invalid index state without masking cancellation.
func MapDomainError(err error) error {
	switch {
	case errors.Is(err, index.ErrInvalidSegment), errors.Is(err, index.ErrInvalidConfig),
		errors.Is(err, index.ErrCapacityExceeded), errors.Is(err, index.ErrInternalState):
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	default:
		return err
	}
}

var (
	ErrCorrupt             = errors.New("semanticpersist: corrupt data")
	ErrUnsupportedVersion  = errors.New("semanticpersist: unsupported version")
	ErrLimitExceeded       = errors.New("semanticpersist: configured limit exceeded")
	ErrPathEscape          = errors.New("semanticpersist: path escapes persistence root")
	ErrGenerationExists    = errors.New("semanticpersist: generation already exists")
	ErrGenerationExhausted = errors.New("semanticpersist: generation ID exhausted")
	ErrSymlink             = errors.New("semanticpersist: symlink is not allowed")
	ErrCurrentMissing      = errors.New("semanticpersist: CURRENT is missing")
	ErrIndeterminate       = errors.New("semanticpersist: save outcome is indeterminate")
	ErrLocked              = errors.New("semanticpersist: persistence operation is locked")
	ErrLockUnsupported     = errors.New("semanticpersist: operation locking is unsupported on this platform")
)

func indeterminateError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrIndeterminate, err)
}

func MapFormatError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, recordcodec.ErrCorrupt),
		errors.Is(err, matrix.ErrCorruptMatrixFile),
		errors.Is(err, hnsw.ErrCorruptGraph):
		if err == recordcodec.ErrCorrupt ||
			err == matrix.ErrCorruptMatrixFile ||
			err == hnsw.ErrCorruptGraph {
			return ErrCorrupt
		}
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	case errors.Is(err, recordcodec.ErrUnsupportedVersion),
		errors.Is(err, matrix.ErrUnsupportedMatrixFileVersion),
		errors.Is(err, hnsw.ErrUnsupportedGraphVersion):
		if err == recordcodec.ErrUnsupportedVersion ||
			err == matrix.ErrUnsupportedMatrixFileVersion ||
			err == hnsw.ErrUnsupportedGraphVersion {
			return ErrUnsupportedVersion
		}
		return fmt.Errorf("%w: %w", ErrUnsupportedVersion, err)
	case errors.Is(err, recordcodec.ErrLimitExceeded),
		errors.Is(err, matrix.ErrMatrixFileLimitExceeded),
		errors.Is(err, hnsw.ErrGraphLimitExceeded):
		if err == recordcodec.ErrLimitExceeded ||
			err == matrix.ErrMatrixFileLimitExceeded ||
			err == hnsw.ErrGraphLimitExceeded {
			return ErrLimitExceeded
		}
		return fmt.Errorf("%w: %w", ErrLimitExceeded, err)
	default:
		return err
	}
}

func mapPersistFSError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, persistfs.ErrSymlink):
		return ErrSymlink
	case errors.Is(err, persistfs.ErrLimitExceeded):
		return ErrLimitExceeded
	case errors.Is(err, persistfs.ErrNotDirectory), errors.Is(err, persistfs.ErrNotRegular), errors.Is(err, persistfs.ErrSizeMismatch):
		return ErrCorrupt
	default:
		return err
	}
}

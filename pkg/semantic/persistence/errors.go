package persistence

import (
	"errors"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

var (
	ErrExpectedGenerationRequired = errors.New("semantic/persistence: expected generation is required")
	ErrStaleGeneration            = errors.New("semantic/persistence: expected generation does not match CURRENT")
	ErrIndexIdentityMismatch      = errors.New("semantic/persistence: index identity does not match persisted lineage")
	ErrImmutableConfigMismatch    = errors.New("semantic/persistence: immutable configuration does not match persisted lineage")
	ErrPersistenceModeMismatch    = errors.New("semantic/persistence: persistence mode does not match persisted lineage")
)

// mapDomainError classifies invalid index state without masking cancellation.
func mapDomainError(err error) error {
	switch {
	case errors.Is(err, index.ErrInvalidSegment), errors.Is(err, index.ErrInvalidConfig),
		errors.Is(err, index.ErrCapacityExceeded), errors.Is(err, index.ErrInternalState):
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	default:
		return err
	}
}

var (
	ErrCorrupt             = errors.New("semantic/persistence: corrupt data")
	ErrUnsupportedVersion  = errors.New("semantic/persistence: unsupported version")
	ErrLimitExceeded       = errors.New("semantic/persistence: configured limit exceeded")
	ErrPathEscape          = errors.New("semantic/persistence: path escapes persistence root")
	ErrGenerationExists    = errors.New("semantic/persistence: generation already exists")
	ErrGenerationExhausted = errors.New("semantic/persistence: generation ID exhausted")
	ErrSymlink             = errors.New("semantic/persistence: symlink is not allowed")
	ErrCurrentMissing      = errors.New("semantic/persistence: CURRENT is missing")
	ErrIndeterminate       = errors.New("semantic/persistence: save outcome is indeterminate")
	ErrLocked              = errors.New("semantic/persistence: persistence operation is locked")
	ErrLockUnsupported     = errors.New("semantic/persistence: operation locking is unsupported on this platform")
)

func indeterminateError(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %v", ErrIndeterminate, err)
}

func mapFormatError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, record.ErrCorrupt),
		errors.Is(err, store.ErrCorruptFile),
		errors.Is(err, hnsw.ErrCorruptGraph):
		if err == record.ErrCorrupt ||
			err == store.ErrCorruptFile ||
			err == hnsw.ErrCorruptGraph {
			return ErrCorrupt
		}
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	case errors.Is(err, record.ErrUnsupportedVersion),
		errors.Is(err, store.ErrUnsupportedVersion),
		errors.Is(err, hnsw.ErrUnsupportedGraphVersion):
		if err == record.ErrUnsupportedVersion ||
			err == store.ErrUnsupportedVersion ||
			err == hnsw.ErrUnsupportedGraphVersion {
			return ErrUnsupportedVersion
		}
		return fmt.Errorf("%w: %w", ErrUnsupportedVersion, err)
	case errors.Is(err, record.ErrLimitExceeded),
		errors.Is(err, store.ErrLimitExceeded),
		errors.Is(err, hnsw.ErrGraphLimitExceeded):
		if err == record.ErrLimitExceeded ||
			err == store.ErrLimitExceeded ||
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
	case errors.Is(err, fsio.ErrSymlink):
		return ErrSymlink
	case errors.Is(err, fsio.ErrLimitExceeded):
		return ErrLimitExceeded
	case errors.Is(err, fsio.ErrNotDirectory), errors.Is(err, fsio.ErrNotRegular), errors.Is(err, fsio.ErrSizeMismatch), errors.Is(err, fsio.ErrDigestMismatch):
		return ErrCorrupt
	default:
		return err
	}
}

package index

import (
	"errors"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

var (
	ErrStaleGeneration         = errors.New("stale generation")
	ErrIndexIdentityMismatch   = errors.New("index ID mismatch")
	ErrImmutableConfigMismatch = errors.New("stored config mismatch")
	ErrPersistenceModeMismatch = errors.New("raw/model index mismatch")

	ErrCorrupt             = errors.New("corrupt index")
	ErrUnsupportedVersion  = errors.New("unsupported format version")
	ErrLimitExceeded       = errors.New("storage limit exceeded")
	ErrPathEscape          = errors.New("path escapes storage root")
	ErrGenerationExists    = errors.New("generation already exists")
	ErrGenerationExhausted = errors.New("generation ID exhausted")
	ErrSymlink             = errors.New("symlink not allowed")
	ErrCurrentMissing      = errors.New("missing CURRENT")

	ErrLocked          = errors.New("store locked")
	ErrLockUnsupported = errors.New("store locking unsupported on this platform")
)

// Only violations in state read from disk imply corruption. Validation of a
// proposed write returns the original error to the caller.
func mapDomainError(err error) error {
	switch {
	case errors.Is(err, ErrInvalidSegment), errors.Is(err, ErrInvalidConfig),
		errors.Is(err, ErrCapacityExceeded), errors.Is(err, ErrInternalState):
		return fmt.Errorf("%w: %w", ErrCorrupt, err)
	default:
		return err
	}
}

// Only classify dependency errors at the storage boundary. The same vector
// error outside persistence need not describe a damaged file or a load limit.
func classifyStorageError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, fsio.ErrSymlink):
		return classifiedError{ErrSymlink, err}
	case errors.Is(err, record.ErrCorrupt),
		errors.Is(err, vector.ErrCorruptFile),
		errors.Is(err, hnsw.ErrCorruptGraph),
		errors.Is(err, fsio.ErrNotDirectory), errors.Is(err, fsio.ErrNotRegular),
		errors.Is(err, fsio.ErrSizeMismatch), errors.Is(err, fsio.ErrDigestMismatch):
		return classifiedError{ErrCorrupt, err}
	case errors.Is(err, record.ErrUnsupportedVersion),
		errors.Is(err, vector.ErrUnsupportedVersion),
		errors.Is(err, hnsw.ErrUnsupportedGraphVersion):
		return classifiedError{ErrUnsupportedVersion, err}
	case errors.Is(err, fsio.ErrLimitExceeded), errors.Is(err, record.ErrLimitExceeded),
		errors.Is(err, vector.ErrLimitExceeded),
		errors.Is(err, hnsw.ErrGraphLimitExceeded):
		return classifiedError{ErrLimitExceeded, err}
	default:
		return err
	}
}

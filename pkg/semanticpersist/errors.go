package semanticpersist

import (
	"errors"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
)

var (
	ErrCorrupt = storage.ErrCorrupt

	ErrUnsupportedVersion = storage.ErrUnsupportedVersion

	ErrLimitExceeded = storage.ErrLimitExceeded

	ErrCurrentMissing = storage.ErrCurrentMissing

	ErrPathEscape = storage.ErrPathEscape
	ErrSymlink    = storage.ErrSymlink

	ErrGenerationExists = storage.ErrGenerationExists

	ErrGenerationExhausted = storage.ErrGenerationExhausted

	ErrIndeterminate              = storage.ErrIndeterminate
	ErrLocked                     = storage.ErrLocked
	ErrLockUnsupported            = storage.ErrLockUnsupported
	ErrExpectedGenerationRequired = errors.New("semanticpersist: expected generation is required")
	ErrStaleGeneration            = errors.New("semanticpersist: expected generation does not match CURRENT")
	ErrIndexIdentityMismatch      = errors.New("semanticpersist: index identity does not match persisted lineage")
	ErrImmutableConfigMismatch    = errors.New("semanticpersist: immutable configuration does not match persisted lineage")
	ErrPersistenceModeMismatch    = errors.New("semanticpersist: persistence mode does not match persisted lineage")
)

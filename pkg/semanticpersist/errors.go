package semanticpersist

import (
	"errors"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

var (
	ErrCorrupt = storagefiles.ErrCorrupt

	ErrUnsupportedVersion = storagefiles.ErrUnsupportedVersion

	ErrLimitExceeded = storagefiles.ErrLimitExceeded

	ErrCurrentMissing = storage.ErrCurrentMissing

	ErrPathEscape = storagefiles.ErrPathEscape
	ErrSymlink    = storagefiles.ErrSymlink

	ErrGenerationExists = storagefiles.ErrGenerationExists

	ErrGenerationExhausted = storagefiles.ErrGenerationExhausted

	ErrIndeterminate              = storage.ErrIndeterminate
	ErrLocked                     = storage.ErrLocked
	ErrLockUnsupported            = storage.ErrLockUnsupported
	ErrExpectedGenerationRequired = errors.New("semanticpersist: expected generation is required")
	ErrStaleGeneration            = errors.New("semanticpersist: expected generation does not match CURRENT")
	ErrIndexIdentityMismatch      = errors.New("semanticpersist: index identity does not match persisted lineage")
	ErrImmutableConfigMismatch    = errors.New("semanticpersist: immutable configuration does not match persisted lineage")
	ErrPersistenceModeMismatch    = errors.New("semanticpersist: persistence mode does not match persisted lineage")
)

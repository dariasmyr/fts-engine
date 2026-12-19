package index

import (
	"context"
	"errors"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
)

func verifyReferencedFile(ctx context.Context, path string, ref binio.FileRef, limit uint64, mode segmentVerification) error {
	err := fsio.VerifyFile(ctx, path, ref, limit, mode == verifyAndSync)
	return corruptMissingReference(mapPersistFSError(err))
}

func corruptMissingReference(err error) error {
	if errors.Is(err, os.ErrNotExist) {
		return ErrCorrupt
	}
	return err
}

// A missing file referenced by a decoded manifest is corruption, unlike a
// missing generation explicitly requested by the caller.
func mapReferencedReadError(err error) error {
	return corruptMissingReference(mapPersistFSError(mapFormatError(err)))
}

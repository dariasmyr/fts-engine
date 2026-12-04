package persistence

import (
	"context"
	"errors"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/currentcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// SetCurrentGeneration validates an existing generation and makes it current.
// Save and CommitAndSave publish new generations without calling this function.
// Normal Load never scans for or promotes orphan generations. Recovery is
// strict: an existing CURRENT must be readable and compatible with the selected
// generation. A corrupt CURRENT returns ErrCorrupt and is left unchanged.
func SetCurrentGeneration(
	ctx context.Context,
	dst string,
	options SetCurrentGenerationOptions,
) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if dst == "" || options.Generation.ID == 0 {
		return ErrCorrupt
	}
	cfg, err := newSettings(options.Limits)
	if err != nil {
		return err
	}
	_, err = withLockedDirectory(dst, requireExisting, cfg, func(op *lockedDirectory) (struct{}, error) {
		return struct{}{}, op.setCurrentGeneration(ctx, options.Generation.ID)
	})
	return err
}

// readCurrentGeneration follows CURRENT without scanning rows for domain validation.
func readCurrentGeneration(ctx context.Context, layout layout, limits Limits) (storedGeneration, error) {
	current, err := readCurrent(ctx, layout, limits)
	if err != nil {
		return storedGeneration{}, err
	}
	persisted, err := readGeneration(ctx, layout, limits, current.GenerationID, &current.ManifestHash)
	return persisted, corruptMissingReference(err)
}

func readCurrent(ctx context.Context, layout layout, limits Limits) (currentcodec.Current, error) {
	if err := ctx.Err(); err != nil {
		return currentcodec.Current{}, err
	}
	data, err := fsio.ReadRegularFile(layout.current, limits.MaxFileBytes)
	if errors.Is(err, os.ErrNotExist) {
		return currentcodec.Current{}, ErrCurrentMissing
	}
	if err != nil {
		return currentcodec.Current{}, mapPersistFSError(err)
	}
	current, err := currentcodec.Decode(data, limits.recordLimits())
	if err != nil {
		return currentcodec.Current{}, mapFormatError(err)
	}
	return current, nil
}

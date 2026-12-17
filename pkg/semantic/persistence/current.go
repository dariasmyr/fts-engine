package persistence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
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
	data, ref, err := readManifest(ctx, layout, limits, current.GenerationID)
	if err != nil {
		return storedGeneration{}, corruptMissingReference(err)
	}
	if ref.SHA256 != current.ManifestHash {
		return storedGeneration{}, ErrCorrupt
	}
	persisted, err := readGenerationFromManifest(ctx, layout, limits, current.GenerationID, data, ref)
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

func (operation *lockedDirectory) setCurrentGeneration(ctx context.Context, id uint64) error {
	candidate, err := readGeneration(ctx, operation.layout, operation.limits, id)
	if err != nil {
		return err
	}

	current, err := readCurrentGeneration(ctx, operation.layout, operation.limits)
	if err == nil {
		if err := index.ValidateMetadata(ctx, current.metadata.IndexMetadata); err != nil {
			return mapDomainError(err)
		}
		if err := checkSameIndex(current.metadata, candidate.metadata.ID, candidate.metadata.Config, candidate.metadata.Pipeline); err != nil {
			return err
		}
	} else if !errors.Is(err, ErrCurrentMissing) {
		return err
	}

	snapshot, err := loadSnapshot(ctx, operation.layout, operation.limits, candidate, candidate.metadata.Config.Representation)
	if err != nil {
		return err
	}
	if _, err := index.Restore(ctx, snapshot); err != nil {
		return mapDomainError(err)
	}
	if err := operation.syncGeneration(candidate.manifest); err != nil {
		return err
	}
	return operation.replaceCurrent(ctx, currentcodec.Current{
		GenerationID: id,
		ManifestHash: candidate.manifestRef.SHA256,
	})
}

func (o *lockedDirectory) publishCurrent(ctx context.Context, current currentcodec.Current) error {
	return o.writeCurrent(ctx, current, ".tmp-current-", o.checkpoints)
}

// replaceCurrent is the recovery path. It shares the commit point and sync protocol
// with save but does not run the save fault checkpoints.
func (o *lockedDirectory) replaceCurrent(ctx context.Context, current currentcodec.Current) error {
	return o.writeCurrent(ctx, current, ".tmp-current-replace-", checkpoints{})
}

func (o *lockedDirectory) writeCurrent(ctx context.Context, current currentcodec.Current, tempPrefix string, checkpoints checkpoints) error {
	layout := o.layout
	if err := checkpoints.before(ctx, checkpointWriteCurrent); err != nil {
		return err
	}
	data, err := currentcodec.Encode(current, o.limits.recordLimits())
	if err != nil {
		return mapFormatError(err)
	}
	name, err := fsio.WriteTempFile(layout.root, tempPrefix, fsio.TempFileOptions{Sync: true}, func(writer io.Writer) error {
		return binio.WriteAll(writer, data)
	})
	if err != nil {
		return err
	}
	defer os.Remove(name)
	if err := checkpoints.after(checkpointWriteCurrent); err != nil {
		return err
	}
	if err := checkpoints.before(ctx, checkpointReplaceCurrent); err != nil {
		return err
	}
	// An operation can only be opened on platforms where we support locking
	// and same-directory atomic rename: Linux, macOS, and FreeBSD.
	if err := os.Rename(name, layout.current); err != nil {
		return fmt.Errorf("semantic/persistence: replace CURRENT: %w", err)
	}
	o.currentReplaced = true
	if err := checkpoints.after(checkpointReplaceCurrent); err != nil {
		return indeterminateError(err)
	}
	if err := checkpoints.before(context.Background(), checkpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	if err := fsio.SyncDirectory(layout.root); err != nil {
		return indeterminateError(err)
	}
	if err := checkpoints.after(checkpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	return nil
}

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
	root string,
	options SetCurrentGenerationOptions,
) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if root == "" || options.Generation.ID == 0 {
		return ErrCorrupt
	}
	cfg, err := newSettings(options.Limits)
	if err != nil {
		return err
	}
	return withOperation(root, existing, cfg, func(operation *operation) error {
		candidate, err := operation.readGeneration(ctx, options.Generation.ID, nil)
		if err != nil {
			return err
		}

		current, err := operation.readCurrentGeneration(ctx)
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

		if _, err := restoreIndex(ctx, operation, candidate); err != nil {
			return err
		}
		if err := operation.syncGeneration(candidate.manifest); err != nil {
			return err
		}
		return operation.replaceCurrent(ctx, currentcodec.Current{
			GenerationID: options.Generation.ID,
			ManifestHash: candidate.manifestRef.SHA256,
		})
	})
}

// readCurrentGeneration follows CURRENT without scanning rows for domain validation.
func (o *operation) readCurrentGeneration(ctx context.Context) (generationDescriptor, error) {
	current, err := o.readCurrent(ctx)
	if err != nil {
		return generationDescriptor{}, err
	}
	persisted, err := o.readGeneration(ctx, current.GenerationID, &current.ManifestHash)
	return persisted, corruptMissingReference(err)
}

func (o *operation) readCurrent(ctx context.Context) (currentcodec.Current, error) {
	if err := ctx.Err(); err != nil {
		return currentcodec.Current{}, err
	}
	data, err := fsio.ReadRegularFile(o.layout.current, o.settings.limits.MaxFileBytes)
	if errors.Is(err, os.ErrNotExist) {
		return currentcodec.Current{}, ErrCurrentMissing
	}
	if err != nil {
		return currentcodec.Current{}, mapPersistFSError(err)
	}
	current, err := currentcodec.Decode(data, o.settings.limits.recordLimits())
	if err != nil {
		return currentcodec.Current{}, mapFormatError(err)
	}
	return current, nil
}

func (o *operation) publishCurrent(ctx context.Context, current currentcodec.Current) error {
	return o.writeCurrent(ctx, current, ".tmp-current-", o.settings.checkpoints)
}

// replaceCurrent is the recovery path. It shares the commit point and sync protocol
// with save but does not run the save fault checkpoints.
func (o *operation) replaceCurrent(ctx context.Context, current currentcodec.Current) error {
	return o.writeCurrent(ctx, current, ".tmp-current-replace-", checkpoints{})
}

func (o *operation) writeCurrent(ctx context.Context, current currentcodec.Current, tempPrefix string, checkpoints checkpoints) error {
	layout := o.layout
	if err := checkpoints.before(ctx, checkpointWriteCurrent); err != nil {
		return err
	}
	data, err := currentcodec.Encode(current, o.settings.limits.recordLimits())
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
	o.publishedToStorage = true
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

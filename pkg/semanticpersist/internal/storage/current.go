package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

// ReadCurrentGeneration follows CURRENT without scanning rows for domain validation.
func (o *Operation) ReadCurrentGeneration(ctx context.Context) (Descriptor, error) {
	head, err := o.ReadCurrentHead(ctx)
	if err != nil {
		return Descriptor{}, err
	}
	persisted, err := o.ReadGeneration(ctx, head.GenerationID, &head.ManifestHash)
	return persisted, CorruptMissingReference(err)
}

func (o *Operation) ReadCurrentHead(ctx context.Context) (generationformat.Head, error) {
	if err := ctx.Err(); err != nil {
		return generationformat.Head{}, err
	}
	data, err := readRegularFile(o.layout.Current, o.settings.Limits.MaxFileBytes)
	if errors.Is(err, os.ErrNotExist) {
		return generationformat.Head{}, ErrCurrentMissing
	}
	if err != nil {
		return generationformat.Head{}, err
	}
	head, err := generationformat.DecodeHead(data, o.settings.Limits.RecordLimits())
	if err != nil {
		return generationformat.Head{}, MapFormatError(err)
	}
	return head, nil
}

func (o *Operation) PublishCurrent(ctx context.Context, head generationformat.Head) error {
	return o.publishCurrent(ctx, head, ".tmp-current-", o.settings.Checkpoints)
}

// ReplaceCurrent is the recovery path. It shares the commit point and sync protocol
// with save but does not run the save fault checkpoints.
func (o *Operation) ReplaceCurrent(ctx context.Context, head generationformat.Head) error {
	return o.publishCurrent(ctx, head, ".tmp-current-replace-", Checkpoints{})
}

func (o *Operation) publishCurrent(ctx context.Context, head generationformat.Head, tempPrefix string, checkpoints Checkpoints) error {
	layout := o.layout
	if err := checkpoints.Before(ctx, CheckpointWriteCurrent); err != nil {
		return err
	}
	data, err := generationformat.EncodeHead(head, o.settings.Limits.RecordLimits())
	if err != nil {
		return MapFormatError(err)
	}
	name, err := persistfs.WriteTempFile(layout.Root, tempPrefix, persistfs.TempFileOptions{Sync: true}, func(writer io.Writer) error {
		return format.WriteAll(writer, data)
	})
	if err != nil {
		return err
	}
	defer os.Remove(name)
	if err := checkpoints.After(CheckpointWriteCurrent); err != nil {
		return err
	}
	if err := checkpoints.Before(ctx, CheckpointReplaceCurrent); err != nil {
		return err
	}
	// An Operation can only be opened on platforms where we support locking
	// and same-directory atomic rename: Linux, macOS, and FreeBSD.
	if err := os.Rename(name, layout.Current); err != nil {
		return fmt.Errorf("semanticpersist: replace CURRENT: %w", err)
	}
	o.publishedToStorage = true
	if err := checkpoints.After(CheckpointReplaceCurrent); err != nil {
		return indeterminateError(err)
	}
	if err := checkpoints.Before(context.Background(), CheckpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	if err := persistfs.SyncDirectory(layout.Root); err != nil {
		return indeterminateError(err)
	}
	if err := checkpoints.After(CheckpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	return nil
}

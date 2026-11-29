package storage

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/generationstore"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

type CurrentFile storagefiles.StoreConfig

func NewCurrentFile(l storagefiles.Layout, cfg storagefiles.Settings) CurrentFile {
	return CurrentFile{Layout: l, Settings: cfg}
}

func OpenCurrentGeneration(
	ctx context.Context,
	l storagefiles.Layout,
	cfg storagefiles.Settings,
) (generationstore.Descriptor, error) {
	persisted, err := ReadCurrentGeneration(ctx, l, cfg)
	if err != nil {
		return generationstore.Descriptor{}, err
	}
	if err := index.ValidateMetadata(ctx, persisted.Metadata.IndexMetadata); err != nil {
		return generationstore.Descriptor{}, storagefiles.MapDomainError(err)
	}
	return persisted, nil
}

// ReadCurrentGeneration reads a wire snapshot for full restore under the
// operation lock. Metadata-only callers use OpenCurrentGeneration instead.
func ReadCurrentGeneration(ctx context.Context, l storagefiles.Layout, cfg storagefiles.Settings) (generationstore.Descriptor, error) {
	head, err := NewCurrentFile(l, cfg).Read(ctx)
	if err != nil {
		return generationstore.Descriptor{}, err
	}
	persisted, err := generationstore.New(l, cfg).Read(
		ctx,
		head.GenerationID,
		&head.ManifestHash,
	)
	return persisted, storagefiles.CorruptMissingReference(err)
}

func (s CurrentFile) Read(ctx context.Context) (generationformat.Head, error) {
	if err := ctx.Err(); err != nil {
		return generationformat.Head{}, err
	}
	data, err := storagefiles.ReadRegularFile(s.Layout.Current, s.Settings.Limits.MaxFileBytes)
	if errors.Is(err, os.ErrNotExist) {
		return generationformat.Head{}, ErrCurrentMissing
	}
	if err != nil {
		return generationformat.Head{}, err
	}
	head, err := generationformat.DecodeHead(data, s.Settings.Limits.RecordLimits())
	if err != nil {
		return generationformat.Head{}, storagefiles.MapFormatError(err)
	}
	return head, nil
}

func (s CurrentFile) Publish(ctx context.Context, head generationformat.Head) error {
	return s.publish(ctx, head, ".tmp-current-")
}

// Replace is the recovery path. It shares the commit point and sync protocol
// with save but does not run the save fault checkpoints.
func (s CurrentFile) Replace(ctx context.Context, head generationformat.Head) error {
	s.Settings.Checkpoints = storagefiles.Checkpoints{}
	return s.publish(ctx, head, ".tmp-current-replace-")
}

func (s CurrentFile) publish(ctx context.Context, head generationformat.Head, tempPrefix string) error {
	layout, checkpoints := s.Layout, s.Settings.Checkpoints
	if err := checkpoints.Before(ctx, storagefiles.CheckpointWriteCurrent); err != nil {
		return err
	}
	data, err := generationformat.EncodeHead(head, s.Settings.Limits.RecordLimits())
	if err != nil {
		return storagefiles.MapFormatError(err)
	}
	name, err := storagefiles.WriteTemporaryData(layout.Root, tempPrefix, data)
	if err != nil {
		return err
	}
	defer os.Remove(name)
	if err := checkpoints.After(storagefiles.CheckpointWriteCurrent); err != nil {
		return err
	}
	if err := checkpoints.Before(ctx, storagefiles.CheckpointReplaceCurrent); err != nil {
		return err
	}
	if err := AtomicReplace(name, layout.Current); err != nil {
		return fmt.Errorf("semanticpersist: replace CURRENT: %w", err)
	}
	if err := checkpoints.After(storagefiles.CheckpointReplaceCurrent); err != nil {
		return indeterminateError(err)
	}
	if err := checkpoints.Before(context.Background(), storagefiles.CheckpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	if err := persistfs.SyncDirectory(layout.Root); err != nil {
		return indeterminateError(err)
	}
	if err := checkpoints.After(storagefiles.CheckpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	return nil
}

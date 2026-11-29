package storage

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/generationstore"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
)

type CurrentFile struct {
	layout      Layout
	limits      Limits
	checkpoints files.Checkpoints
}

func NewCurrentFile(l Layout, cfg Settings) CurrentFile {
	return CurrentFile{layout: l, limits: cfg.Limits, checkpoints: cfg.Checkpoints}
}

func OpenCurrentGeneration(
	ctx context.Context,
	l Layout,
	cfg Settings,
) (generationstore.Descriptor, error) {
	persisted, err := ReadCurrentGeneration(ctx, l, cfg)
	if err != nil {
		return generationstore.Descriptor{}, err
	}
	if err := generationstore.ValidateIndexMetadata(ctx, persisted.Metadata); err != nil {
		return generationstore.Descriptor{}, err
	}
	return persisted, nil
}

// ReadCurrentGeneration reads a wire snapshot for full restore under the
// operation lock. Metadata-only callers use OpenCurrentGeneration instead.
func ReadCurrentGeneration(ctx context.Context, l Layout, cfg Settings) (generationstore.Descriptor, error) {
	head, err := NewCurrentFile(l, cfg).Read(ctx)
	if err != nil {
		return generationstore.Descriptor{}, err
	}
	persisted, err := generationstore.New(l, cfg).Read(
		ctx,
		head.GenerationID,
		&head.ManifestHash,
	)
	return persisted, CorruptMissingReference(err)
}

func (s CurrentFile) Read(ctx context.Context) (generationformat.Head, error) {
	if err := ctx.Err(); err != nil {
		return generationformat.Head{}, err
	}
	data, err := files.ReadRegularFile(s.layout.Current, s.limits.MaxFileBytes)
	if errors.Is(err, os.ErrNotExist) {
		return generationformat.Head{}, ErrCurrentMissing
	}
	if err != nil {
		return generationformat.Head{}, err
	}
	head, err := generationformat.DecodeHead(data, s.limits.RecordLimits())
	if err != nil {
		return generationformat.Head{}, files.MapFormatError(err)
	}
	return head, nil
}

func (s CurrentFile) Publish(ctx context.Context, head generationformat.Head) error {
	return s.publish(ctx, head, ".tmp-current-")
}

// Replace is the recovery path. It shares the commit point and sync protocol
// with export but does not run the export fault checkpoints.
func (s CurrentFile) Replace(ctx context.Context, head generationformat.Head) error {
	s.checkpoints = files.Checkpoints{}
	return s.publish(ctx, head, ".tmp-current-replace-")
}

func (s CurrentFile) publish(ctx context.Context, head generationformat.Head, tempPrefix string) error {
	if err := s.checkpoints.Before(ctx, files.CheckpointWriteCurrent); err != nil {
		return err
	}
	data, err := generationformat.EncodeHead(head, s.limits.RecordLimits())
	if err != nil {
		return files.MapFormatError(err)
	}
	name, err := files.WriteTemporaryData(s.layout.Root, tempPrefix, data)
	if err != nil {
		return err
	}
	defer os.Remove(name)
	if err := s.checkpoints.After(files.CheckpointWriteCurrent); err != nil {
		return err
	}
	if err := s.checkpoints.Before(ctx, files.CheckpointReplaceCurrent); err != nil {
		return err
	}
	if err := AtomicReplace(name, s.layout.Current); err != nil {
		return fmt.Errorf("semanticpersist: replace CURRENT: %w", err)
	}
	if err := s.checkpoints.After(files.CheckpointReplaceCurrent); err != nil {
		return indeterminateError(err)
	}
	if err := s.checkpoints.Before(context.Background(), files.CheckpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	if err := persistfs.SyncDirectory(s.layout.Root); err != nil {
		return indeterminateError(err)
	}
	if err := s.checkpoints.After(files.CheckpointSyncRoot); err != nil {
		return indeterminateError(err)
	}
	return nil
}

package semanticpersist

import (
	"context"
	"errors"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/generationstore"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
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
	cfg, err := storagefiles.NewSettings(storagefiles.Limits(options.Limits))
	if err != nil {
		return err
	}
	return storage.WithOperation(root, storage.Existing, func(operation *storage.Operation) error {
		l := operation.Layout
		generations := generationstore.New(l, cfg)
		candidate, err := generations.Read(
			ctx,
			options.Generation.ID,
			nil,
		)
		if err != nil {
			return err
		}

		current, err := storage.OpenCurrentGeneration(ctx, l, cfg)
		if err == nil {
			if err := checkSameIndex(current.Metadata, candidate.Metadata.ID, candidate.Metadata.Config, candidate.Metadata.Pipeline); err != nil {
				return err
			}
		} else if !errors.Is(err, ErrCurrentMissing) {
			return err
		}

		if _, err := restoreIndex(ctx, candidate, segment.New(l, cfg)); err != nil {
			return err
		}
		if err := generationstore.SyncSaved(l, candidate.Manifest); err != nil {
			return err
		}
		if err := storage.NewCurrentFile(l, cfg).Replace(
			ctx,
			generationformat.Head{
				GenerationID: options.Generation.ID,
				ManifestHash: candidate.ManifestRef.SHA256,
			},
		); err != nil {
			return err
		}
		operation.MarkPublished()
		return nil
	})
}

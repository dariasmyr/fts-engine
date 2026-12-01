package semanticpersist

import (
	"context"
	"errors"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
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
	cfg, err := storage.NewSettings(storage.Limits(options.Limits))
	if err != nil {
		return err
	}
	return storage.WithOperation(root, storage.Existing, cfg, func(operation *storage.Operation) error {
		candidate, err := operation.ReadGeneration(ctx, options.Generation.ID, nil)
		if err != nil {
			return err
		}

		current, err := operation.ReadCurrentGeneration(ctx)
		if err == nil {
			if err := index.ValidateMetadata(ctx, current.Metadata.IndexMetadata); err != nil {
				return storage.MapDomainError(err)
			}
			if err := checkSameIndex(current.Metadata, candidate.Metadata.ID, candidate.Metadata.Config, candidate.Metadata.Pipeline); err != nil {
				return err
			}
		} else if !errors.Is(err, ErrCurrentMissing) {
			return err
		}

		if _, err := restoreIndex(ctx, operation, candidate); err != nil {
			return err
		}
		if err := operation.SyncGeneration(candidate.Manifest); err != nil {
			return err
		}
		return operation.ReplaceCurrent(ctx, generationformat.Head{
			GenerationID: options.Generation.ID,
			ManifestHash: candidate.ManifestRef.SHA256,
		})
	})
}

package semanticpersist

import (
	"context"
	"errors"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// PruneResult reports entries completely removed by Prune.
type PruneResult storage.RemovalCounts

// Prune removes generations outside the retention set, segment objects not
// reachable from any retained manifest, and recognized save temporary entries.
// It holds the operation lock throughout. Unknown entries and symlinks are never removed.
func Prune(ctx context.Context, root string, options PruneOptions) (PruneResult, error) {
	cfg, err := storage.NewSettings(storage.Limits(options.Limits))
	if err != nil {
		return PruneResult{}, err
	}
	if ctx == nil {
		return PruneResult{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return PruneResult{}, err
	}
	if root == "" || options.RetainGenerations <= 0 {
		return PruneResult{}, ErrCorrupt
	}
	return storage.WithOperationResult(root, storage.Existing, cfg, func(operation *storage.Operation) (PruneResult, error) {
		return pruneLocked(ctx, operation, options.RetainGenerations)
	})
}

func pruneLocked(ctx context.Context, operation *storage.Operation, retainGenerations int) (PruneResult, error) {
	var result PruneResult

	current, err := operation.ReadCurrentGeneration(ctx)
	if err != nil {
		return result, err
	}
	if err := index.ValidateMetadata(ctx, current.Metadata.IndexMetadata); err != nil {
		return result, storage.MapDomainError(err)
	}
	if err := verifyPruneSegments(ctx, operation, current.Manifest.Segments); err != nil {
		return result, storage.CorruptMissingReference(err)
	}

	ids, err := operation.GenerationIDs()
	if err != nil {
		return result, err
	}
	slices.SortFunc(ids, func(a, b uint64) int {
		switch {
		case a > b:
			return -1
		case a < b:
			return 1
		default:
			return 0
		}
	})

	retained := map[uint64]struct{}{current.ID: {}}
	reachable := make(map[string]struct{})
	addReachable(reachable, current.Manifest)
	for _, id := range ids {
		if len(retained) >= retainGenerations || id >= current.ID {
			continue
		}
		persisted, openErr := operation.ReadGeneration(ctx, id, nil)
		if openErr == nil {
			openErr = storage.MapDomainError(index.ValidateMetadata(ctx, persisted.Metadata.IndexMetadata))
		}
		if openErr == nil {
			openErr = verifyPruneSegments(ctx, operation, persisted.Manifest.Segments)
		}
		if openErr == nil {
			retained[id] = struct{}{}
			addReachable(reachable, persisted.Manifest)
			continue
		}
		if ctx.Err() != nil {
			return result, ctx.Err()
		}
		if !errors.Is(openErr, ErrCorrupt) {
			return result, openErr
		}
	}

	removed, err := operation.RemoveUnretained(ctx, retained, reachable)
	return PruneResult(removed), err
}

func addReachable(reachable map[string]struct{}, manifest generationformat.Manifest) {
	for _, segment := range manifest.Segments {
		reachable[segment.ObjectID] = struct{}{}
	}
}

func verifyPruneSegments(ctx context.Context, operation *storage.Operation, refs []generationformat.SegmentRef) error {
	for i, ref := range refs {
		if i%16 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if err := operation.VerifyAndSyncSegmentFiles(ctx, ref); err != nil {
			return err
		}
	}
	return nil
}

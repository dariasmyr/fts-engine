package semanticpersist

import (
	"context"
	"errors"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/generationstore"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// PruneResult reports entries completely removed by Prune.
type PruneResult storage.RemovalCounts

// Prune removes generations outside the retention set, segment objects not
// reachable from any retained manifest, and recognized save temporary entries.
// It holds the operation lock for the complete operation.
func Prune(ctx context.Context, root string, options PruneOptions) (PruneResult, error) {
	cfg, err := storagefiles.NewSettings(storagefiles.Limits(options.Limits))
	if err != nil {
		return PruneResult{}, err
	}
	return prune(ctx, root, options.RetainGenerations, cfg)
}

// Unknown entries and symlinks are never removed.
func prune(
	ctx context.Context,
	root string,
	retainGenerations int,
	cfg storagefiles.Settings,
) (PruneResult, error) {
	if ctx == nil {
		return PruneResult{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return PruneResult{}, err
	}
	if root == "" || retainGenerations <= 0 {
		return PruneResult{}, ErrCorrupt
	}
	return storage.WithOperationResult(root, storage.Existing, func(operation *storage.Operation) (PruneResult, error) {
		return pruneLocked(ctx, operation.Layout, retainGenerations, cfg)
	})
}

func pruneLocked(ctx context.Context, l storagefiles.Layout, retainGenerations int, cfg storagefiles.Settings) (PruneResult, error) {
	var result PruneResult

	generations := generationstore.New(l, cfg)
	segments := segment.New(l, cfg)
	current, err := storage.OpenCurrentGeneration(ctx, l, cfg)
	if err != nil {
		return result, err
	}
	if err := validatePruneGeneration(ctx, current, segments); err != nil {
		return result, storagefiles.CorruptMissingReference(err)
	}

	ids, err := generationstore.IDs(l)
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
		persisted, openErr := generations.Open(ctx, id, nil)
		if openErr == nil {
			openErr = validatePruneGeneration(ctx, persisted, segments)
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

	removed, err := storage.RemoveUnretained(ctx, l, retained, reachable)
	return PruneResult(removed), err
}

func addReachable(reachable map[string]struct{}, manifest generationformat.Manifest) {
	for _, segment := range manifest.Segments {
		reachable[segment.ObjectID] = struct{}{}
	}
}

func validatePruneGeneration(ctx context.Context, persisted generationstore.Descriptor, store segment.Store) error {
	for i, ref := range persisted.Manifest.Segments {
		if i%16 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if err := store.Verify(ctx, ref); err != nil {
			return err
		}
	}
	return nil
}

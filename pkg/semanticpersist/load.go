package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Load restores the current generation fully into memory and returns its token
// for the next optimistic Save.
func Load(
	ctx context.Context,
	root string,
	options LoadOptions,
) (*semantic.Index, Generation, error) {
	cfg, err := prepareLoad(ctx, root, options)
	if err != nil {
		return nil, Generation{}, err
	}

	loaded, err := withStorageOperationResult(root, operationLayoutExisting, func(operation *storageOperation) (loadOperationResult, error) {
		head, persisted, err := openCurrentGeneration(ctx, operation.layout, cfg)
		if err != nil {
			return loadOperationResult{}, err
		}
		index, err := restoreIndex(
			ctx,
			persisted,
			newSegmentStore(operation.layout, cfg),
		)
		if err != nil {
			return loadOperationResult{}, corruptMissingReference(err)
		}
		return loadOperationResult{
			index:      index,
			generation: Generation{ID: head.GenerationID},
		}, nil
	})
	if err != nil {
		return nil, Generation{}, err
	}
	return loaded.index, loaded.generation, nil
}

func prepareLoad(ctx context.Context, root string, options LoadOptions) (settings, error) {
	if ctx == nil {
		return settings{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return settings{}, err
	}
	if root == "" {
		return settings{}, ErrCorrupt
	}
	return newSettings(options.Limits)
}

type loadOperationResult struct {
	index      *semantic.Index
	generation Generation
}

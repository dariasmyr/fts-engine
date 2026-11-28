package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

// LoadService restores the current model-backed service generation fully into
// memory and returns its token for the next optimistic save.
func LoadService(
	ctx context.Context,
	root string,
	client embedding.Client,
	options LoadOptions,
) (*service.Service, Generation, error) {
	cfg, err := prepareLoad(ctx, root, options)
	if err != nil {
		return nil, Generation{}, err
	}
	if client == nil {
		return nil, Generation{}, service.ErrModelServiceUnavailable
	}
	model := client.Model()
	if model.Validate() != nil {
		return nil, Generation{}, service.ErrModelServiceUnavailable
	}

	loaded, err := withStorageOperationResult(root, operationLayoutExisting, func(operation *storageOperation) (serviceLoadResult, error) {
		persisted, generation, err := openCurrentGeneration(ctx, operation.layout, cfg)
		if err != nil {
			return serviceLoadResult{}, err
		}
		indexConfig, err := indexConfigFromFormat(persisted.state.Config)
		if err != nil {
			return serviceLoadResult{}, mapFormatError(err)
		}
		pipeline, err := optionalPipelineFromFormat(persisted.state.Pipeline, indexConfig)
		if err != nil {
			return serviceLoadResult{}, mapFormatError(err)
		}
		if pipeline == nil || pipeline.Model != model {
			return serviceLoadResult{}, service.ErrModelServiceUnavailable
		}

		index, err := restoreIndex(ctx, persisted, newSegmentStore(operation.layout, cfg))
		if err != nil {
			return serviceLoadResult{}, corruptMissingReference(err)
		}
		restored, err := service.Restore(index, client, *pipeline)
		if err != nil {
			return serviceLoadResult{}, err
		}
		return serviceLoadResult{service: restored, generation: generation}, nil
	})
	if err != nil {
		return nil, Generation{}, err
	}
	return loaded.service, loaded.generation, nil
}

type serviceLoadResult struct {
	service    *service.Service
	generation Generation
}

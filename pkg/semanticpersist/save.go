package semanticpersist

import (
	"context"
	"errors"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

// Save writes the committed index to dir as a new generation. It rejects
// pending mutations and requires ExpectedCurrentGeneration to match CURRENT.
func Save(
	ctx context.Context,
	dir string,
	index *index.Index,
	options SaveOptions,
) (Generation, error) {
	cfg, err := saveSettings(options)
	if err != nil {
		return Generation{}, err
	}
	if index == nil {
		return Generation{}, ErrCorrupt
	}
	if options.Pipeline != nil {
		pipeline := *options.Pipeline
		options.Pipeline = &pipeline
	}
	return saveCommitted(
		ctx,
		dir,
		index.CommittedData,
		options.Pipeline,
		*options.ExpectedCurrentGeneration,
		cfg,
	)
}

// CommitAndSave prepares an index snapshot with pending changes, writes it to dir using
// optimistic generation matching, and only then makes it searchable. Mutations are blocked
// during the operation; searches continue against the previous committed view.
// A failure before CURRENT replacement leaves the batch pending for retry.
func CommitAndSave(
	ctx context.Context,
	dir string,
	index *index.Index,
	options SaveOptions,
) (Generation, error) {
	cfg, err := saveSettings(options)
	if err != nil {
		return Generation{}, err
	}
	if index == nil {
		return Generation{}, ErrCorrupt
	}
	if options.Pipeline != nil {
		pipeline := *options.Pipeline
		options.Pipeline = &pipeline
	}
	return commitAndSave(
		ctx,
		dir,
		index.Commit,
		options.Pipeline,
		*options.ExpectedCurrentGeneration,
		cfg,
	)
}

// SaveService writes a committed model-backed service using its own
// pipeline. It rejects pending mutations and caller-supplied pipelines.
func SaveService(ctx context.Context, dir string, svc *service.Service, options SaveOptions) (Generation, error) {
	cfg, pipeline, err := serviceSaveSettings(svc, options)
	if err != nil {
		return Generation{}, err
	}
	return saveCommitted(ctx, dir, svc.CommittedData, &pipeline, *options.ExpectedCurrentGeneration, cfg)
}

// CommitAndSaveService durably commits a model-backed service using its
// own pipeline and the same publication guarantees as CommitAndSave.
func CommitAndSaveService(ctx context.Context, dir string, svc *service.Service, options SaveOptions) (Generation, error) {
	cfg, pipeline, err := serviceSaveSettings(svc, options)
	if err != nil {
		return Generation{}, err
	}
	return commitAndSave(ctx, dir, svc.Commit, &pipeline, *options.ExpectedCurrentGeneration, cfg)
}

func serviceSaveSettings(svc *service.Service, options SaveOptions) (storagefiles.Settings, service.PipelineConfig, error) {
	cfg, err := saveSettings(options)
	if err != nil {
		return storagefiles.Settings{}, service.PipelineConfig{}, err
	}
	if svc == nil {
		return storagefiles.Settings{}, service.PipelineConfig{}, ErrCorrupt
	}
	contract, ok := svc.Config()
	if !ok {
		return storagefiles.Settings{}, service.PipelineConfig{}, service.ErrModelServiceUnavailable
	}
	if options.Pipeline != nil {
		return storagefiles.Settings{}, service.PipelineConfig{}, fmt.Errorf("%w: a service save uses its own pipeline", ErrImmutableConfigMismatch)
	}
	return cfg, contract.Pipeline, nil
}

func saveSettings(options SaveOptions) (storagefiles.Settings, error) {
	if options.ExpectedCurrentGeneration == nil {
		return storagefiles.Settings{}, ErrExpectedGenerationRequired
	}
	return storagefiles.NewSettings(storagefiles.Limits(options.Limits))
}

func commitAndSave(
	ctx context.Context,
	root string,
	commit func(context.Context, ...index.BeforePublish) error,
	pipeline *service.PipelineConfig,
	expectedCurrentGeneration Generation,
	cfg storagefiles.Settings,
) (Generation, error) {
	if ctx == nil {
		return Generation{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	if root == "" || commit == nil {
		return Generation{}, ErrCorrupt
	}
	var generation Generation
	var writeErr error
	err := commit(ctx, func(metadata index.IndexMetadata, segmentIndexes []*hnsw.Index) error {
		generation, writeErr = writeAndPublishGeneration(
			ctx,
			root,
			metadata,
			segmentIndexes,
			pipeline,
			expectedCurrentGeneration,
			cfg,
		)
		if errors.Is(writeErr, ErrIndeterminate) {
			// State transition boundary: CURRENT may already reference the candidate,
			// so the matching in-memory view must be published before returning.
			return nil
		}
		return writeErr
	})
	if err != nil {
		return generation, err
	}
	return generation, writeErr
}

func saveCommitted(
	ctx context.Context,
	root string,
	committedData func(context.Context) (index.IndexMetadata, []*hnsw.Index, error),
	pipeline *service.PipelineConfig,
	expectedCurrentGeneration Generation,
	cfg storagefiles.Settings,
) (Generation, error) {
	if ctx == nil {
		return Generation{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Generation{}, err
	}
	if root == "" || committedData == nil {
		return Generation{}, ErrCorrupt
	}
	metadata, segmentIndexes, err := committedData(ctx)
	if err != nil {
		return Generation{}, err
	}
	return writeAndPublishGeneration(ctx, root, metadata, segmentIndexes, pipeline, expectedCurrentGeneration, cfg)
}

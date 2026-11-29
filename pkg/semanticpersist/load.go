package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Loaded is the current index or model-backed service and its generation token.
// Exactly one of Index and Service is set on success. Model-backed loads do not
// expose the mutable raw index.
type Loaded struct {
	Index      *index.Index
	Service    *service.Service
	Generation Generation
}

// Load restores CURRENT under one operation lock. If a client is supplied,
// Load checks its model before reading the segment objects and binds it to
// the restored index. Wire and header validation runs before the model check;
// semantic row checks (including references on stale rows) run once during
// index reconstruction, after reading the segment objects.
func Load(ctx context.Context, root string, options LoadOptions) (Loaded, error) {
	cfg, err := loadSettings(ctx, root, options.Limits)
	if err != nil {
		return Loaded{}, err
	}
	client := options.Client
	var model embedding.Model
	if client != nil {
		model = client.Model()
		if model.Validate() != nil {
			return Loaded{}, service.ErrModelServiceUnavailable
		}
	}

	loaded, err := storage.WithOperationResult(root, storage.Existing, func(operation *storage.Operation) (Loaded, error) {
		persisted, err := storage.ReadCurrentGeneration(ctx, operation.Layout, cfg)
		if err != nil {
			return Loaded{}, err
		}
		pipeline := persisted.Metadata.Pipeline
		if client != nil && (pipeline == nil || pipeline.Model != model) {
			return Loaded{}, service.ErrModelServiceUnavailable
		}
		index, err := restoreIndex(ctx, persisted, segment.New(operation.Layout, cfg))
		if err != nil {
			return Loaded{}, storagefiles.CorruptMissingReference(err)
		}
		generation := Generation{ID: persisted.ID}
		if client == nil {
			return Loaded{Index: index, Generation: generation}, nil
		}
		svc, err := service.Restore(index, client, *pipeline)
		if err != nil {
			return Loaded{}, err
		}
		return Loaded{Service: svc, Generation: generation}, nil
	})
	// Closing the operation can fail even if reconstruction succeeded.
	// Do not return a loaded index together with that error.
	if err != nil {
		return Loaded{}, err
	}
	return loaded, nil
}

func loadSettings(ctx context.Context, root string, limits Limits) (storagefiles.Settings, error) {
	if ctx == nil {
		return storagefiles.Settings{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return storagefiles.Settings{}, err
	}
	if root == "" {
		return storagefiles.Settings{}, ErrCorrupt
	}
	return storagefiles.NewSettings(storagefiles.Limits(limits))
}

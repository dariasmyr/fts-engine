package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/segment"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Loaded is the current index and its token for the next optimistic ExportTo.
// Service is non-nil only when LoadOptions.Client is supplied and uses Index.
type Loaded struct {
	Index      *index.Index
	Service    *service.Service
	Generation Generation
}

// Load restores CURRENT under one operation lock. If a client is supplied,
// Load checks its model before reading the segment objects and binds it to
// the restored index. Full row validation runs during index reconstruction,
// after reading the segment objects.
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
			return Loaded{}, storage.CorruptMissingReference(err)
		}
		result := Loaded{Index: index, Generation: Generation{ID: persisted.ID}}
		if client != nil {
			result.Service, err = service.Restore(index, client, *pipeline)
			if err != nil {
				return Loaded{}, err
			}
		}
		return result, nil
	})
	// Closing the operation can fail even if reconstruction succeeded.
	// Do not return a loaded index together with that error.
	if err != nil {
		return Loaded{}, err
	}
	return loaded, nil
}

func loadSettings(ctx context.Context, root string, limits Limits) (storage.Settings, error) {
	if ctx == nil {
		return storage.Settings{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return storage.Settings{}, err
	}
	if root == "" {
		return storage.Settings{}, ErrCorrupt
	}
	return storage.NewSettings(storage.Limits(limits))
}

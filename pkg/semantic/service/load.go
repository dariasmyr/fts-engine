package service

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic"
)

// Restore binds a persisted index to its saved model pipeline. It performs no
// persistence I/O and applies no configuration defaults.
func Restore(
	index *semantic.Index,
	client embedding.Client,
	saved PipelineConfig,
) (*Service, error) {
	if index == nil || client == nil || index.Config().ValidateCanonical() != nil ||
		saved.ValidateCanonical(index.Config()) != nil || client.Model() != saved.Model {
		return nil, ErrModelServiceUnavailable
	}

	config := Config{Index: index.Config(), Pipeline: saved}
	components, err := prepareRestoredModelService(client, config)
	if err != nil {
		return nil, err
	}
	if components.config != config {
		return nil, ErrModelServiceUnavailable
	}
	service, err := NewService(index, components.encoder, components.encoder)
	if err != nil {
		return nil, err
	}
	pipeline := saved
	service.pipeline = &pipeline
	return service, nil
}

package service

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

// Restore binds a persisted index to its saved model pipeline. It performs no
// persistence I/O and applies no configuration defaults.
func Restore(
	idx *index.Index,
	client embedding.Client,
	saved PipelineConfig,
) (*Service, error) {
	if idx == nil || client == nil || idx.Config().ValidateCanonical() != nil ||
		saved.ValidateCanonical(idx.Config()) != nil || client.Model() != saved.Model {
		return nil, ErrModelServiceUnavailable
	}

	config := Config{Index: idx.Config(), Pipeline: saved}
	encoder, err := newBuiltInEncoder(client, config)
	if err != nil {
		return nil, err
	}
	service, err := NewService(idx, encoder, encoder)
	if err != nil {
		return nil, err
	}
	pipeline := saved
	service.pipeline = &pipeline
	return service, nil
}

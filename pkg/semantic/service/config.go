package service

import (
	"errors"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
)

const (
	defaultMaxChunksPerDocument    = 64
	defaultMaxLiveVectors          = 1_000_000
	defaultMaxSearchResults        = 20
	defaultMaxChunkCandidates      = 200
	defaultMaxChunksPerDocumentHit = 3
)

// Config combines an Index contract with its model-backed pipeline contract.
type Config struct {
	Index    index.Config
	Pipeline encoding.PipelineContract
	// Persistence is nil for a memory-only service.
	Persistence *PersistenceConfig
}

// PersistenceConfig controls creation of a new storage root. Neither field is persisted.
type PersistenceConfig struct {
	Path   string
	Limits persistence.Limits
}

// DefaultConfig returns the canonical defaults for model.
func DefaultConfig(model embedding.Model) (Config, error) {
	if err := model.Validate(); err != nil {
		return Config{}, err
	}
	maxChunkBytes := min(model.ContextTokens, 4096)
	targetBytes := max(1, maxChunkBytes*3/4)
	c := Config{
		Index: index.Config{
			Dimensions: model.Dimensions,

			Operational: index.OperationalLimits{
				Capacity:  index.CapacityLimits{MaxLiveVectors: defaultMaxLiveVectors},
				Ingestion: index.IngestionLimits{MaxChunksPerDocument: defaultMaxChunksPerDocument},
				Search: index.SearchLimits{
					MaxResults:         defaultMaxSearchResults,
					MaxCandidateChunks: defaultMaxChunkCandidates,
					MaxChunksPerResult: defaultMaxChunksPerDocumentHit,
				},
			},
		},
		Pipeline: encoding.PipelineContract{
			Model: model,
			Chunking: chunk.Config{
				TargetBytes:  targetBytes,
				MaxBytes:     maxChunkBytes,
				OverlapBytes: min(targetBytes-1, maxChunkBytes/8),
			},
			EncodingBehaviorVersion: encoding.CurrentEncodingBehaviorVersion,
		},
	}
	return c.normalized()
}

// Validate checks whether c can be normalized into a valid new service config.
func (c Config) Validate() error { _, err := c.normalized(); return err }

func (c Config) normalized() (Config, error) {
	if p := c.Persistence; p != nil && (p.Path == "" || p.Limits.Validate() != nil) {
		return Config{}, ErrInvalidConfig
	}
	indexConfig, err := c.Index.NormalizeForNew()
	if err != nil {
		return Config{}, ErrInvalidConfig
	}
	c.Index = indexConfig
	pipeline, err := c.Pipeline.NormalizeForNew(indexConfig)
	if errors.Is(err, encoding.ErrUnsupportedEncodingBehavior) {
		return Config{}, ErrUnsupportedEncodingBehavior
	}
	if err != nil {
		return Config{}, ErrInvalidConfig
	}
	c.Pipeline = pipeline
	return c, nil
}

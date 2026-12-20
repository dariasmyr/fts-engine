package service

import (
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

const (
	defaultMaxChunksPerDocument = 64
	defaultMaxLiveVectors       = 1_000_000
	defaultMaxSearchResults     = 20
	defaultMaxChunkCandidates   = 200
)

// Config combines an Index contract with its model-backed pipeline contract.
type Config struct {
	Index    index.Config
	Pipeline index.PipelineContract
	// Persistence is nil for a memory-only service.
	Persistence *PersistenceConfig
}

// PersistenceConfig controls creation of a new storage root. Neither field is persisted.
type PersistenceConfig struct {
	Path   string
	Limits index.Limits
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
				},
			},
		},
		Pipeline: index.PipelineContract{
			Model: model,
			Chunking: chunk.Config{
				TargetBytes:  targetBytes,
				MaxBytes:     maxChunkBytes,
				OverlapBytes: min(targetBytes-1, maxChunkBytes/8),
			},
			EncodingBehaviorVersion: index.CurrentEncodingBehaviorVersion,
		},
	}
	return c.normalized()
}

// Validate checks whether c can be normalized into a valid new service config.
// Index, pipeline and storage errors retain their index package categories.
func (c Config) Validate() error { _, err := c.normalized(); return err }

func (c Config) normalized() (Config, error) {
	if p := c.Persistence; p != nil {
		if p.Path == "" {
			return Config{}, fmt.Errorf("%w: persistence path is empty", ErrInvalidConfig)
		}
		if err := p.Limits.Validate(); err != nil {
			return Config{}, err
		}
	}
	indexConfig, err := c.Index.NormalizeForNew()
	if err != nil {
		return Config{}, err
	}
	c.Index = indexConfig
	pipeline, err := c.Pipeline.NormalizeForNew(indexConfig)
	if err != nil {
		return Config{}, err
	}
	c.Pipeline = pipeline
	return c, nil
}

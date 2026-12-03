package encoding

import (
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

// InputLimits bounds text and vector material created by one encoding call.
type InputLimits struct {
	MaxFields         int
	MaxSourceBytes    uint64
	MaxChunks         int
	MaxEmbeddingBytes uint64
}

// ChunkSplitter splits one UTF-8 text into byte ranges. Implementations used
// by concurrent Service operations must be safe for concurrent use.
type ChunkSplitter interface {
	Split(text string) ([]chunk.Range, error)
}

// PipelineConfig configures document and query encoding independently.
type PipelineConfig struct {
	Client         embedding.Client
	Splitter       ChunkSplitter
	DocumentLimits InputLimits
	QueryLimits    InputLimits
}

// Validate checks the pipeline configuration.
func (c PipelineConfig) Validate() error {
	_, err := NewPipeline(c)
	return err
}

// Pipeline prepares source documents and queries as semantic vectors.
type Pipeline struct {
	splitter       ChunkSplitter
	client         embedding.Client
	documentLimits InputLimits
	queryLimits    InputLimits
	dimensions     int
	documentPrefix string
	queryPrefix    string
}

// NewPipeline constructs one pipeline for document and query preparation. A nil
// splitter encodes each field or query as one whole chunk.
func NewPipeline(config PipelineConfig) (*Pipeline, error) {
	if config.Client == nil {
		return nil, ErrInvalidConfig
	}
	model := config.Client.Model()
	if err := model.Validate(); err != nil ||
		validateInputLimits(config.DocumentLimits, model.Dimensions) != nil ||
		validateInputLimits(config.QueryLimits, model.Dimensions) != nil {
		return nil, ErrInvalidConfig
	}
	return &Pipeline{
		splitter:       config.Splitter,
		client:         config.Client,
		documentLimits: config.DocumentLimits,
		queryLimits:    config.QueryLimits,
		dimensions:     model.Dimensions,
		documentPrefix: model.DocumentPrefix,
		queryPrefix:    model.QueryPrefix,
	}, nil
}

func validateInputLimits(limits InputLimits, dimensions int) error {
	if limits.MaxFields <= 0 || limits.MaxSourceBytes == 0 || limits.MaxChunks <= 0 ||
		limits.MaxEmbeddingBytes == 0 || dimensions <= 0 || uint64(dimensions) > math.MaxUint64/4 {
		return ErrInvalidConfig
	}
	bytesPerVector := uint64(dimensions) * 4
	if limits.MaxEmbeddingBytes < bytesPerVector ||
		uint64(limits.MaxChunks) > math.MaxUint64/bytesPerVector {
		return ErrInvalidConfig
	}
	return nil
}

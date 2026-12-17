package encoding

import (
	"context"
	"math"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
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

// EncodeDocument prepares a source document for indexing.
func (e *Pipeline) EncodeDocument(ctx context.Context, doc document.Document) ([]index.ChunkEmbedding, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	inputs, err := documentInputs(ctx, e.splitter, doc, e.documentLimits, true)
	if err != nil {
		return nil, err
	}
	vectors, err := embedTexts(ctx, e.client, e.dimensions, inputs.texts, e.documentPrefix, e.documentLimits)
	if err != nil {
		return nil, err
	}
	result := make([]index.ChunkEmbedding, len(inputs.chunks))
	for i, input := range inputs.chunks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result[i] = index.ChunkEmbedding{
			Ref: index.Ref{
				ID:        documentChunkID(input.field, int(input.ordinal), e.splitter == nil),
				DocID:     doc.ID,
				Field:     input.field,
				Ordinal:   input.ordinal,
				StartByte: input.startByte,
				EndByte:   input.endByte,
			},
			Embedding: vectors[i],
		}
	}
	return result, nil
}

// EncodeQueryDocument prepares an advanced structured query document.
func (e *Pipeline) EncodeQueryDocument(
	ctx context.Context,
	doc document.Document,
) ([][]float32, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	inputs, err := documentInputs(ctx, e.splitter, doc, e.queryLimits, false)
	if err != nil {
		return nil, err
	}
	return embedTexts(ctx, e.client, e.dimensions, inputs.texts, e.queryPrefix, e.queryLimits)
}

// EncodeQuery prepares a direct text query with the configured splitter. With
// no splitter, the complete query is encoded as one input.
func (e *Pipeline) EncodeQuery(
	ctx context.Context,
	text string,
) ([][]float32, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if text == "" || !utf8.ValidString(text) {
		return nil, ErrInvalidQuery
	}
	inputs, err := queryInputs(ctx, e.splitter, e.queryLimits, text)
	if err != nil {
		return nil, err
	}
	return embedTexts(ctx, e.client, e.dimensions, inputs, e.queryPrefix, e.queryLimits)
}

package encoding

import (
	"context"
	"fmt"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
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
		return nil, fmt.Errorf("%w: missing embedding client", ErrInvalidConfig)
	}
	model := config.Client.Model()
	if err := model.Validate(); err != nil {
		return nil, fmt.Errorf("%w: client model: %w", ErrInvalidConfig, err)
	}
	if err := validateInputLimits(config.DocumentLimits, model.Dimensions); err != nil {
		return nil, fmt.Errorf("DocumentLimits: %w", err)
	}
	if err := validateInputLimits(config.QueryLimits, model.Dimensions); err != nil {
		return nil, fmt.Errorf("QueryLimits: %w", err)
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
	switch {
	case limits.MaxFields <= 0:
		return fmt.Errorf("%w: MaxFields=%d must be positive", ErrInvalidConfig, limits.MaxFields)
	case limits.MaxSourceBytes == 0:
		return fmt.Errorf("%w: MaxSourceBytes=0 (min 1)", ErrInvalidConfig)
	case limits.MaxChunks <= 0:
		return fmt.Errorf("%w: MaxChunks=%d must be positive", ErrInvalidConfig, limits.MaxChunks)
	case dimensions <= 0 || uint64(dimensions) > math.MaxUint64/4:
		return fmt.Errorf("%w: invalid vector dimensions %d", ErrInvalidConfig, dimensions)
	}
	bytesPerVector := uint64(dimensions) * 4
	if limits.MaxEmbeddingBytes < bytesPerVector {
		return fmt.Errorf("%w: MaxEmbeddingBytes=%d cannot fit one vector of %d bytes", ErrInvalidConfig, limits.MaxEmbeddingBytes, bytesPerVector)
	}
	if uint64(limits.MaxChunks) > math.MaxUint64/bytesPerVector {
		return fmt.Errorf("%w: MaxChunks=%d overflows the byte count for %d dimensions", ErrInvalidConfig, limits.MaxChunks, dimensions)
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
	return e.bindDocument(ctx, doc, inputs, vectors)
}

// EncodeDocuments groups chunks across documents without changing per-document
// limits or splitting rules. The result follows the input document order.
func (e *Pipeline) EncodeDocuments(ctx context.Context, docs []document.Document, maxTexts int) ([][]index.ChunkEmbedding, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if maxTexts < 1 {
		return nil, fmt.Errorf("%w: maxTexts must be positive", ErrInvalidConfig)
	}
	limit := e.documentLimits.MaxEmbeddingBytes / (uint64(e.dimensions) * 4)
	if uint64(maxTexts) > limit {
		maxTexts = int(limit)
	}
	inputs := make([]documentInputBatch, len(docs))
	var texts []string
	for i, doc := range docs {
		batch, err := documentInputs(ctx, e.splitter, doc, e.documentLimits, true)
		if err != nil {
			return nil, fmt.Errorf("document %q: %w", doc.ID, err)
		}
		if uint64(len(batch.texts)) > limit {
			return nil, fmt.Errorf("%w: document %q exceeds MaxEmbeddingBytes", ErrInputLimitExceeded, doc.ID)
		}
		inputs[i] = batch
		texts = append(texts, batch.texts...)
	}
	vectors := make([][]float32, 0, len(texts))
	for group := range slices.Chunk(texts, maxTexts) {
		rows, err := embedTexts(ctx, e.client, e.dimensions, group, e.documentPrefix, e.documentLimits)
		if err != nil {
			return nil, err
		}
		vectors = append(vectors, rows...)
	}
	result := make([][]index.ChunkEmbedding, len(docs))
	for i, doc := range docs {
		n := len(inputs[i].chunks)
		chunks, err := e.bindDocument(ctx, doc, inputs[i], vectors[:n])
		if err != nil {
			return nil, err
		}
		result[i] = chunks
		vectors = vectors[n:]
	}
	return result, nil
}

func (e *Pipeline) bindDocument(ctx context.Context, doc document.Document, inputs documentInputBatch, vectors [][]float32) ([]index.ChunkEmbedding, error) {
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
	if text == "" {
		return nil, fmt.Errorf("%w: empty text", ErrInvalidQuery)
	}
	if !utf8.ValidString(text) {
		return nil, fmt.Errorf("%w: invalid UTF-8", ErrInvalidQuery)
	}
	inputs, err := queryInputs(ctx, e.splitter, e.queryLimits, text)
	if err != nil {
		return nil, err
	}
	return embedTexts(ctx, e.client, e.dimensions, inputs, e.queryPrefix, e.queryLimits)
}

package encoding

import (
	"context"
	"fmt"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// EncodeDocument prepares a source document for indexing.
func (e *Pipeline) EncodeDocument(ctx context.Context, document fts.Document) ([]index.ChunkEmbedding, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	inputs, err := e.documentInputs(ctx, document, e.documentLimits, true)
	if err != nil {
		return nil, err
	}
	vectors, err := e.embedTexts(ctx, inputs.texts, e.documentPrefix, e.documentLimits)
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
				DocID:     document.ID,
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
	document fts.Document,
) ([][]float32, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	inputs, err := e.documentInputs(ctx, document, e.queryLimits, false)
	if err != nil {
		return nil, err
	}
	return e.embedTexts(ctx, inputs.texts, e.queryPrefix, e.queryLimits)
}

type documentInput struct {
	field              string
	ordinal            uint32
	startByte, endByte uint64
	text               string
}

type documentInputBatch struct {
	texts  []string
	chunks []documentInput // Only collected when encoding documents for indexing.
}

func (e *Pipeline) documentInputs(
	ctx context.Context,
	document fts.Document,
	limits InputLimits,
	includeRefs bool,
) (documentInputBatch, error) {
	if err := ctx.Err(); err != nil {
		return documentInputBatch{}, err
	}
	if document.ID == "" || !utf8.ValidString(string(document.ID)) || len(document.Fields) == 0 {
		return documentInputBatch{}, ErrInvalidDocument
	}
	if len(document.Fields) > limits.MaxFields {
		return documentInputBatch{}, fmt.Errorf(
			"%w: fields %d exceed %d",
			ErrInputLimitExceeded,
			len(document.Fields),
			limits.MaxFields,
		)
	}

	fields := make([]string, 0, len(document.Fields))
	var totalBytes uint64
	for field, value := range document.Fields {
		if err := ctx.Err(); err != nil {
			return documentInputBatch{}, err
		}
		text := fieldText(value)
		if field == "" || !utf8.ValidString(field) || text == "" || !utf8.ValidString(text) {
			return documentInputBatch{}, ErrInvalidDocument
		}
		if uint64(len(text)) > limits.MaxSourceBytes-totalBytes {
			return documentInputBatch{}, fmt.Errorf("%w: source bytes exceed %d", ErrInputLimitExceeded, limits.MaxSourceBytes)
		}
		totalBytes += uint64(len(text))
		fields = append(fields, field)
	}
	slices.Sort(fields)

	var inputs documentInputBatch
	capacity := min(len(fields), limits.MaxChunks)
	if includeRefs {
		inputs.chunks = make([]documentInput, 0, capacity)
	} else {
		inputs.texts = make([]string, 0, capacity)
	}
	remaining := limits.MaxChunks
	for _, field := range fields {
		if err := ctx.Err(); err != nil {
			return documentInputBatch{}, err
		}
		if remaining <= 0 {
			return documentInputBatch{}, fmt.Errorf("%w: chunks exceed %d", ErrInputLimitExceeded, limits.MaxChunks)
		}
		text := fieldText(document.Fields[field])
		ranges, err := splitPipelineText(e.splitter, text)
		if err != nil {
			return documentInputBatch{}, fmt.Errorf("%w: field %q: %w", ErrInvalidDocument, field, err)
		}
		if len(ranges) == 0 {
			return documentInputBatch{}, fmt.Errorf("%w: field %q produced no chunks", ErrInvalidDocument, field)
		}
		if len(ranges) > remaining || uint64(len(ranges)-1) > math.MaxUint32 {
			return documentInputBatch{}, fmt.Errorf("%w: chunks exceed %d", ErrInputLimitExceeded, limits.MaxChunks)
		}
		for ordinal, byteRange := range ranges {
			if err := ctx.Err(); err != nil {
				return documentInputBatch{}, err
			}
			if err := byteRange.Validate(text); err != nil {
				return documentInputBatch{}, fmt.Errorf("%w: field %q: %w", ErrInvalidDocument, field, err)
			}
			chunkText := text[byteRange.StartByte:byteRange.EndByte]
			if !includeRefs {
				inputs.texts = append(inputs.texts, chunkText)
				continue
			}
			inputs.chunks = append(inputs.chunks, documentInput{
				field:     field,
				ordinal:   uint32(ordinal),
				startByte: uint64(byteRange.StartByte),
				endByte:   uint64(byteRange.EndByte),
				text:      chunkText,
			})
		}
		remaining -= len(ranges)
	}
	if includeRefs {
		inputs.texts = make([]string, len(inputs.chunks))
		for i, chunk := range inputs.chunks {
			inputs.texts[i] = chunk.text
		}
	}
	return inputs, nil
}

func fieldText(value fts.FieldData) string {
	if value.Text != "" {
		return value.Text
	}
	return value.Value
}

func documentChunkID(field string, ordinal int, whole bool) index.ChunkID {
	if whole {
		if field == fts.DefaultField {
			return "_whole"
		}
		return index.ChunkID("_whole/" + field)
	}
	id := fmt.Sprintf("chunk-%06d", ordinal)
	if field != fts.DefaultField {
		id = field + "/" + id
	}
	return index.ChunkID(id)
}

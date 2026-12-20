package encoding

import (
	"context"
	"fmt"
	"math"
	"slices"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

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

func documentInputs(
	ctx context.Context,
	splitter ChunkSplitter, doc document.Document,
	limits InputLimits,
	includeRefs bool,
) (documentInputBatch, error) {
	if err := ctx.Err(); err != nil {
		return documentInputBatch{}, err
	}
	switch {
	case doc.ID == "":
		return documentInputBatch{}, fmt.Errorf("%w: empty document ID", ErrInvalidDocument)
	case !utf8.ValidString(string(doc.ID)):
		return documentInputBatch{}, fmt.Errorf("%w: invalid UTF-8 in document ID", ErrInvalidDocument)
	case len(doc.Fields) == 0:
		return documentInputBatch{}, fmt.Errorf("%w: no fields", ErrInvalidDocument)
	}
	if len(doc.Fields) > limits.MaxFields {
		return documentInputBatch{}, fmt.Errorf(
			"%w: %d fields exceed MaxFields=%d",
			ErrInputLimitExceeded,
			len(doc.Fields),
			limits.MaxFields,
		)
	}

	fields := make([]string, 0, len(doc.Fields))
	var totalBytes uint64
	for field, value := range doc.Fields {
		if err := ctx.Err(); err != nil {
			return documentInputBatch{}, err
		}
		text := value.Content()
		switch {
		case field == "":
			return documentInputBatch{}, fmt.Errorf("%w: empty field name", ErrInvalidDocument)
		case !utf8.ValidString(field):
			return documentInputBatch{}, fmt.Errorf("%w: invalid UTF-8 in field name", ErrInvalidDocument)
		case text == "":
			return documentInputBatch{}, fmt.Errorf("%w: empty field %q", ErrInvalidDocument, field)
		case !utf8.ValidString(text):
			return documentInputBatch{}, fmt.Errorf("%w: invalid UTF-8 in field %q", ErrInvalidDocument, field)
		}
		if uint64(len(text)) > limits.MaxSourceBytes-totalBytes {
			return documentInputBatch{}, fmt.Errorf("%w: %d source bytes plus %d in field %q exceed MaxSourceBytes=%d",
				ErrInputLimitExceeded, totalBytes, len(text), field, limits.MaxSourceBytes)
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
			return documentInputBatch{}, fmt.Errorf("%w: reached MaxChunks=%d before field %q", ErrInputLimitExceeded, limits.MaxChunks, field)
		}
		text := doc.Fields[field].Content()
		ranges, err := splitPipelineText(splitter, text)
		if err != nil {
			return documentInputBatch{}, fmt.Errorf("%w: field %q: %w", ErrInvalidDocument, field, err)
		}
		if len(ranges) == 0 {
			return documentInputBatch{}, fmt.Errorf("%w: field %q produced no chunks", ErrInvalidDocument, field)
		}
		if len(ranges) > remaining {
			return documentInputBatch{}, fmt.Errorf("%w: field %q produced %d chunks, %d remaining of MaxChunks=%d",
				ErrInputLimitExceeded, field, len(ranges), remaining, limits.MaxChunks)
		}
		if uint64(len(ranges)-1) > math.MaxUint32 {
			return documentInputBatch{}, fmt.Errorf("%w: field %q has %d chunks, ordinal exceeds uint32", ErrInputLimitExceeded, field, len(ranges))
		}
		for ordinal, byteRange := range ranges {
			if err := ctx.Err(); err != nil {
				return documentInputBatch{}, err
			}
			if err := byteRange.Validate(text); err != nil {
				return documentInputBatch{}, fmt.Errorf("%w: field %q chunk %d: %w", ErrInvalidDocument, field, ordinal, err)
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

func documentChunkID(field string, ordinal int, whole bool) index.ChunkID {
	if whole {
		if field == document.DefaultField {
			return "_whole"
		}
		return index.ChunkID("_whole/" + field)
	}
	id := fmt.Sprintf("chunk-%06d", ordinal)
	if field != document.DefaultField {
		id = field + "/" + id
	}
	return index.ChunkID(id)
}

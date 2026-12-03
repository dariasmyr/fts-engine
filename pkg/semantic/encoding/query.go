package encoding

import (
	"context"
	"fmt"
	"unicode/utf8"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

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
	inputs, err := e.queryInputs(ctx, text)
	if err != nil {
		return nil, err
	}
	return e.embedTexts(ctx, inputs, e.queryPrefix, e.queryLimits)
}

func (e *Pipeline) queryInputs(ctx context.Context, text string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if uint64(len(text)) > e.queryLimits.MaxSourceBytes {
		return nil, fmt.Errorf(
			"%w: query bytes exceed %d",
			ErrInputLimitExceeded,
			e.queryLimits.MaxSourceBytes,
		)
	}
	ranges, err := splitPipelineText(e.splitter, text)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	if len(ranges) == 0 {
		return nil, ErrInvalidQuery
	}
	if len(ranges) > e.queryLimits.MaxChunks {
		return nil, fmt.Errorf(
			"%w: query chunks exceed %d",
			ErrInputLimitExceeded,
			e.queryLimits.MaxChunks,
		)
	}

	inputs := make([]string, len(ranges))
	for i, byteRange := range ranges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := byteRange.Validate(text); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
		}
		inputs[i] = text[byteRange.StartByte:byteRange.EndByte]
	}
	return inputs, nil
}

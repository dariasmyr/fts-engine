package encoding

import (
	"context"
	"fmt"
)

func queryInputs(ctx context.Context, splitter ChunkSplitter, limits InputLimits, text string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if uint64(len(text)) > limits.MaxSourceBytes {
		return nil, fmt.Errorf(
			"%w: query bytes exceed %d",
			ErrInputLimitExceeded,
			limits.MaxSourceBytes,
		)
	}
	ranges, err := splitPipelineText(splitter, text)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidQuery, err)
	}
	if len(ranges) == 0 {
		return nil, ErrInvalidQuery
	}
	if len(ranges) > limits.MaxChunks {
		return nil, fmt.Errorf(
			"%w: query chunks exceed %d",
			ErrInputLimitExceeded,
			limits.MaxChunks,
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

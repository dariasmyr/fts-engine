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
			"%w: query size %d bytes exceeds MaxSourceBytes=%d",
			ErrInputLimitExceeded,
			len(text),
			limits.MaxSourceBytes,
		)
	}
	ranges, err := splitPipelineText(splitter, text)
	if err != nil {
		return nil, fmt.Errorf("%w: split text: %w", ErrInvalidQuery, err)
	}
	if len(ranges) == 0 {
		return nil, fmt.Errorf("%w: splitter returned no chunks", ErrInvalidQuery)
	}
	if len(ranges) > limits.MaxChunks {
		return nil, fmt.Errorf(
			"%w: %d query chunks exceed MaxChunks=%d",
			ErrInputLimitExceeded,
			len(ranges),
			limits.MaxChunks,
		)
	}

	inputs := make([]string, len(ranges))
	for i, byteRange := range ranges {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := byteRange.Validate(text); err != nil {
			return nil, fmt.Errorf("%w: chunk %d: %w", ErrInvalidQuery, i, err)
		}
		inputs[i] = text[byteRange.StartByte:byteRange.EndByte]
	}
	return inputs, nil
}

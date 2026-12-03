package encoding

import (
	"context"
	"fmt"
	"math"
)

func (e *Pipeline) embedTexts(
	ctx context.Context,
	inputs []string,
	prefix string,
	limits InputLimits,
) ([][]float32, error) {
	bytesPerVector := uint64(e.dimensions) * 4
	if e.dimensions <= 0 || uint64(e.dimensions) > math.MaxUint64/4 ||
		uint64(len(inputs)) > math.MaxUint64/bytesPerVector ||
		uint64(len(inputs))*bytesPerVector > limits.MaxEmbeddingBytes {
		return nil, fmt.Errorf(
			"%w: embeddings exceed %d bytes",
			ErrInputLimitExceeded,
			limits.MaxEmbeddingBytes,
		)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	texts := inputs
	if prefix != "" {
		texts = make([]string, len(inputs))
		for i, input := range inputs {
			texts[i] = prefix + input
		}
	}
	vectors, err := e.client.Embed(ctx, texts)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(vectors) != len(inputs) {
		return nil, fmt.Errorf(
			"%w: got %d vectors for %d inputs",
			ErrEmbeddingCountMismatch,
			len(vectors),
			len(inputs),
		)
	}
	return vectors, nil
}

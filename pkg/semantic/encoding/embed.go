package encoding

import (
	"context"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

func embedTexts(
	ctx context.Context,
	client embedding.Client, dimensions int, inputs []string,
	prefix string,
	limits InputLimits,
) ([][]float32, error) {
	if dimensions <= 0 || uint64(dimensions) > math.MaxUint64/4 {
		return nil, fmt.Errorf("%w: invalid vector dimensions %d", ErrInputLimitExceeded, dimensions)
	}
	bytesPerVector := uint64(dimensions) * 4
	if uint64(len(inputs)) > limits.MaxEmbeddingBytes/bytesPerVector {
		return nil, fmt.Errorf("%w: %d vectors of %d bytes exceed MaxEmbeddingBytes=%d",
			ErrInputLimitExceeded, len(inputs), bytesPerVector, limits.MaxEmbeddingBytes)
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
	vectors, err := client.Embed(ctx, texts)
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

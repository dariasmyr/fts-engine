package matrix

import (
	"context"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func FuzzDecodeMatrixFile(f *testing.F) {
	matrix := testMatrix(f, 2, vector.MetricL2Squared, [][]float32{{1, 2}, {3, 4}})
	seed, _ := encodeTestMatrix(f, matrix)
	limits := testMatrixLimits(matrix)
	f.Add(seed)
	f.Add([]byte("SVEC"))
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, _, err := DecodeMatrixFile(context.Background(), data, limits)
		if err != nil {
			return
		}
		if decoded == nil || decoded.Spec().Dimensions() <= 0 || decoded.Spec().Dimensions() > limits.MaxDimensions || decoded.Len() > limits.MaxVectors {
			t.Fatalf("decoded matrix shape: dimensions=%d rows=%d", decoded.Spec().Dimensions(), decoded.Len())
		}
	})
}

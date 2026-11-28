package hnswformat

import (
	"context"
	"testing"
)

func FuzzDecodeVectorFile(f *testing.F) {
	seed, limits := testVectorFile(f, 4, 2)
	f.Add(seed)
	f.Add([]byte("SVEC"))
	f.Fuzz(func(t *testing.T, data []byte) {
		matrix, _, err := DecodeVectorFile(context.Background(), data, limits)
		if err != nil {
			return
		}
		if matrix == nil {
			t.Fatal("decoded vector store is nil")
		}
		dimensions := matrix.Spec().Dimensions()
		if dimensions <= 0 || dimensions > limits.MaxDimensions {
			t.Fatalf("decoded vector shape: dimensions=%d", dimensions)
		}
		if matrix.Len() > limits.MaxVectors {
			t.Fatalf("decoded vector count exceeds limit")
		}
	})
}

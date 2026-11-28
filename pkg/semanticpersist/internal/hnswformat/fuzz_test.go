package hnswformat

import (
	"bytes"
	"context"
	"crypto/sha256"
	"reflect"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func FuzzDecodeVectorFile(f *testing.F) {
	seed, limits := testVectorFile(f, 4, 2)
	f.Add(seed)
	f.Add([]byte("SVEC"))
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, _, err := DecodeVectorFile(context.Background(), data, limits)
		if err != nil {
			return
		}
		if decoded.Matrix == nil {
			t.Fatal("decoded vector store is nil")
		}
		dimensions := decoded.Matrix.Spec().Dimensions()
		if dimensions <= 0 || dimensions > limits.MaxDimensions {
			t.Fatalf("decoded vector shape: dimensions=%d", dimensions)
		}
		if decoded.Matrix.Len() > limits.MaxVectors {
			t.Fatalf("decoded vector count exceeds limit")
		}
	})
}

func FuzzDecodeGraph(f *testing.F) {
	limits := graphDecodeConfig{
		MaxGraphBytes: 1 << 20,
		MaxVectors:    128,
		MaxLinks:      4096,
		MaxDimensions: 128,
		MaxLevel:      63,
	}
	vectorHash := sha256.Sum256([]byte("vectors"))
	seedGraph := graphRecord{
		Dimensions: 2,
		Metric:     uint8(vector.MetricL2Squared),
		Build: graphBuildInfo{
			BuildVersion: 1, LevelGeneratorVersion: 1,
			MaxNeighbors: 2, LevelZeroMaxNeighbors: 4, EfConstruction: 2,
		},
		Vectors:          FileRef{Size: 1, SHA256: vectorHash},
		Level0Offsets:    []uint32{0},
		UpperNodeOffsets: []uint32{0},
		UpperLinkOffsets: []uint32{0},
	}
	var output bytes.Buffer
	if _, err := encodeGraph(&output, seedGraph); err != nil {
		f.Fatal(err)
	}
	f.Add(output.Bytes())
	f.Add([]byte(graphMagic))
	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, _, err := decodeGraph(context.Background(), data, limits)
		if err != nil {
			return
		}
		var encoded bytes.Buffer
		if _, err := encodeGraph(&encoded, decoded); err != nil {
			t.Fatalf("encodeGraph(decoded graph): %v", err)
		}
		roundTrip, _, err := decodeGraph(context.Background(), encoded.Bytes(), limits)
		if err != nil || !reflect.DeepEqual(roundTrip, decoded) {
			t.Fatalf("graph round trip failed: %v", err)
		}
	})
}

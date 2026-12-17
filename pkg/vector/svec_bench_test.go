package vector_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func BenchmarkSVEC(b *testing.B) {
	const rows, dimensions = 25_000, 768
	limits := vector.FileLimits{MaxVectors: rows, MaxDimensions: dimensions, MaxVectorBytes: rows * dimensions * 4}
	row := make([]float32, dimensions)
	spec, err := vector.NewSpec(dimensions)
	if err != nil {
		b.Fatal(err)
	}
	m, err := vector.NewFloat32MatrixFromVectors(spec, rows, func(yield func(vector.Vector, error) bool) {
		for i := range rows {
			for j := range row {
				row[j] = float32(((i+1)*(j+3))%1009+1) / 1009
			}
			if !yield(spec.PrepareInto(row, row)) {
				return
			}
		}
	})
	if err != nil {
		b.Fatal(err)
	}
	size, err := vector.FileSize(rows, dimensions)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Encode", func(b *testing.B) {
		b.SetBytes(int64(size))
		for b.Loop() {
			if _, err := vector.Write(b.Context(), io.Discard, m, limits); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Decode", func(b *testing.B) {
		var encoded bytes.Buffer
		encoded.Grow(int(size))
		if _, err := vector.Write(b.Context(), &encoded, m, limits); err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(size))
		for b.Loop() {
			if _, _, err := vector.Read(b.Context(), bytes.NewReader(encoded.Bytes()), uint64(encoded.Len()), limits); err != nil {
				b.Fatal(err)
			}
		}
	})
}

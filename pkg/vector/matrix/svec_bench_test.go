package matrix_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func BenchmarkSVEC(b *testing.B) {
	const rows, dimensions = 25_000, 768
	limits := matrix.FileLimits{MaxVectors: rows, MaxDimensions: dimensions, MaxVectorBytes: rows * dimensions * 4}
	builder, err := matrix.NewBuilder(dimensions, vector.MetricL2Squared, rows)
	if err != nil {
		b.Fatal(err)
	}
	row := make([]float32, dimensions)
	for i := range rows {
		for j := range row {
			row[j] = float32((i+1)*(j+3)%1009) / 1009
		}
		if err := builder.Add(row); err != nil {
			b.Fatal(err)
		}
	}
	m, err := builder.Build()
	if err != nil {
		b.Fatal(err)
	}
	size, err := matrix.FileSize(rows, dimensions)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Encode", func(b *testing.B) {
		b.SetBytes(int64(size))
		for b.Loop() {
			if _, err := matrix.Write(b.Context(), io.Discard, m, limits); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Decode", func(b *testing.B) {
		var encoded bytes.Buffer
		encoded.Grow(int(size))
		if _, err := matrix.Write(b.Context(), &encoded, m, limits); err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(size))
		for b.Loop() {
			if _, _, err := matrix.Decode(b.Context(), encoded.Bytes(), limits); err != nil {
				b.Fatal(err)
			}
		}
	})
}

package store_test

import (
	"bytes"
	"io"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

func BenchmarkSVEC(b *testing.B) {
	const rows, dimensions = 25_000, 768
	limits := store.FileLimits{MaxVectors: rows, MaxDimensions: dimensions, MaxVectorBytes: rows * dimensions * 4}
	mutable, err := store.NewMutable(dimensions, vector.MetricL2Squared, rows)
	if err != nil {
		b.Fatal(err)
	}
	row := make([]float32, dimensions)
	spec, err := vector.NewSpec(dimensions, vector.MetricL2Squared)
	if err != nil {
		b.Fatal(err)
	}
	for i := range rows {
		for j := range row {
			row[j] = float32((i+1)*(j+3)%1009) / 1009
		}
		value, err := spec.PrepareInto(row, row)
		if err != nil {
			b.Fatal(err)
		}
		if err := mutable.Append(value); err != nil {
			b.Fatal(err)
		}
	}
	m, err := mutable.Seal()
	if err != nil {
		b.Fatal(err)
	}
	size, err := store.FileSize(rows, dimensions)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Encode", func(b *testing.B) {
		b.SetBytes(int64(size))
		for b.Loop() {
			if _, err := store.Write(b.Context(), io.Discard, m, limits); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Decode", func(b *testing.B) {
		var encoded bytes.Buffer
		encoded.Grow(int(size))
		if _, err := store.Write(b.Context(), &encoded, m, limits); err != nil {
			b.Fatal(err)
		}
		b.SetBytes(int64(size))
		for b.Loop() {
			if _, _, err := store.Read(b.Context(), bytes.NewReader(encoded.Bytes()), uint64(encoded.Len()), limits); err != nil {
				b.Fatal(err)
			}
		}
	})
}

package vector

import (
	"testing"
)

var matrixBenchmarkResult *Float32Matrix

func BenchmarkFloat32MatrixConstruction(b *testing.B) {
	const (
		rows       = 256
		dimensions = 768
	)
	spec, err := NewSpec(dimensions)
	if err != nil {
		b.Fatal(err)
	}
	flat := make([]float32, rows*dimensions)
	for i := range flat {
		flat[i] = float32(i%101) / 101
	}
	values := make([]Vector, rows)
	for row := range rows {
		start := row * dimensions
		values[row], err = spec.Prepare(flat[start : start+dimensions])
		if err != nil {
			b.Fatal(err)
		}
	}
	sourceRows := make([][]float32, rows)
	for row := range rows {
		start := row * dimensions
		sourceRows[row] = flat[start : start+dimensions]
	}
	source, err := NewFloat32Matrix(spec, sourceRows)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("Raw", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			matrixBenchmarkResult, err = NewFloat32Matrix(spec, sourceRows)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Prepared", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			matrixBenchmarkResult, err = NewFloat32MatrixFromVectors(spec, rows, func(yield func(Vector, error) bool) {
				for _, value := range values {
					if !yield(value, nil) {
						return
					}
				}
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("StoredRows", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			matrixBenchmarkResult, err = NewFloat32MatrixFromVectors(spec, rows, func(yield func(Vector, error) bool) {
				for row := range rows {
					if !yield(source.Row(Ordinal(row))) {
						return
					}
				}
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

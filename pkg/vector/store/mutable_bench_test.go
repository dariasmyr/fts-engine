package store

import (
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

var matrixBuilderBenchmarkResult *Dense

func BenchmarkMatrixBuilderBulk(b *testing.B) {
	const (
		rows       = 256
		dimensions = 768
	)
	spec, err := vector.NewSpec(dimensions, vector.MetricL2Squared)
	if err != nil {
		b.Fatal(err)
	}
	flat := make([]float32, rows*dimensions)
	for i := range flat {
		flat[i] = float32(i%101) / 101
	}
	values := make([]vector.Value, rows)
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
	source, err := New(dimensions, vector.MetricL2Squared, sourceRows)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("AddCanonical", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			builder, err := NewMutable(dimensions, vector.MetricL2Squared, rows)
			if err != nil {
				b.Fatal(err)
			}
			for row := range rows {
				start := row * dimensions
				if err := builder.AppendCanonical(flat[start : start+dimensions]); err != nil {
					b.Fatal(err)
				}
			}
			matrixBuilderBenchmarkResult, err = builder.Seal()
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("AddValue", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			builder, err := NewMutable(dimensions, vector.MetricL2Squared, rows)
			if err != nil {
				b.Fatal(err)
			}
			for row := range rows {
				if err := builder.AppendValue(values[row]); err != nil {
					b.Fatal(err)
				}
			}
			matrixBuilderBenchmarkResult, err = builder.Seal()
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("AddRow", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			builder, err := NewMutable(dimensions, vector.MetricL2Squared, rows)
			if err != nil {
				b.Fatal(err)
			}
			for row := range rows {
				if err := builder.AppendRow(source, vector.Ordinal(row)); err != nil {
					b.Fatal(err)
				}
			}
			matrixBuilderBenchmarkResult, err = builder.Seal()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

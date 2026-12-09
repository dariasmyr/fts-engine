package store

import (
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

var mutableBenchmarkResult *Dense

func BenchmarkMutableAppend(b *testing.B) {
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

	b.Run("Raw", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			mutable, err := NewMutable(dimensions, vector.MetricL2Squared, rows)
			if err != nil {
				b.Fatal(err)
			}
			for row := range rows {
				start := row * dimensions
				v, err := spec.Prepare(flat[start : start+dimensions])
				if err != nil {
					b.Fatal(err)
				}
				if err := mutable.Append(v); err != nil {
					b.Fatal(err)
				}
			}
			mutableBenchmarkResult, err = mutable.Seal()
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Prepared", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			mutable, err := NewMutable(dimensions, vector.MetricL2Squared, rows)
			if err != nil {
				b.Fatal(err)
			}
			for row := range rows {
				if err := mutable.Append(values[row]); err != nil {
					b.Fatal(err)
				}
			}
			mutableBenchmarkResult, err = mutable.Seal()
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("AppendRow", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			mutable, err := NewMutable(dimensions, vector.MetricL2Squared, rows)
			if err != nil {
				b.Fatal(err)
			}
			for row := range rows {
				if err := mutable.AppendRow(source, vector.Ordinal(row)); err != nil {
					b.Fatal(err)
				}
			}
			mutableBenchmarkResult, err = mutable.Seal()
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

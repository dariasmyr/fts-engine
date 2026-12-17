//go:build arm64 && go1.27 && goexperiment.simd

package bench

import (
	"fmt"
	"math"
	"simd"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/dot"
)

func BenchmarkDotFloat64SIMDVariants(b *testing.B) {
	variants := []struct {
		name string
		dot  func([]float32, []float32) float64
	}{
		{name: "scalar-8x-float64", dot: dotFloat32EightAccumulators},
		{name: "portable-float32", dot: dotFloat32PortableSIMD},
		{name: "arch-widen-float64", dot: dot.Float32},
	}
	for _, dimensions := range []int{128, 384, 768, 1024} {
		a, c := newFloat32BenchmarkVectors(dimensions)
		for _, variant := range variants {
			b.Run(fmt.Sprintf("dimensions=%d/%s", dimensions, variant.name), func(b *testing.B) {
				b.ReportAllocs()
				var result float64
				for b.Loop() {
					result = variant.dot(a, c)
				}
				float32BenchmarkResult = result
			})
		}
	}
}

func TestDotFloat32PortableSIMDNumericalError(t *testing.T) {
	for _, dimensions := range []int{128, 384, 768, 1024} {
		a, b := newFloat32BenchmarkVectors(dimensions)
		want := dotFloat32SingleAccumulator(a, b)
		got := dotFloat32PortableSIMD(a, b)
		t.Logf(
			"dimensions=%d absolute-error=%.9g relative-error=%.9g",
			dimensions,
			math.Abs(got-want),
			math.Abs((got-want)/want),
		)
	}
}

func dotFloat32PortableSIMD(a, b []float32) float64 {
	var accumulator simd.Float32s
	lanes := accumulator.Len()
	i := 0
	for ; i+lanes <= len(a); i += lanes {
		av := simd.LoadFloat32s(a[i : i+lanes])
		bv := simd.LoadFloat32s(b[i : i+lanes])
		accumulator = av.MulAdd(bv, accumulator)
	}
	if i < len(a) {
		av, _ := simd.LoadFloat32sPart(a[i:])
		bv, _ := simd.LoadFloat32sPart(b[i:])
		accumulator = av.MulAdd(bv, accumulator)
	}
	var laneSums [16]float32 // Go 1.27 supports SIMD vectors up to 512 bits.
	accumulator.Store(laneSums[:lanes])
	var sum float64
	for _, laneSum := range laneSums[:lanes] {
		sum += float64(laneSum)
	}
	return sum
}

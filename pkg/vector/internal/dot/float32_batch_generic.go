//go:build !arm64

package dot

func Float32Batch2(target, v0, v1 []float32) (float64, float64) {
	return Float32(target, v0), Float32(target, v1)
}

func Float32Batch4(target, v0, v1, v2, v3 []float32) [4]float64 {
	return [4]float64{
		Float32(target, v0),
		Float32(target, v1),
		Float32(target, v2),
		Float32(target, v3),
	}
}

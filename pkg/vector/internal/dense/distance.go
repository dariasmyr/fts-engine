package dense

import "github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/dot"

func CosineDistance(a, b []float32) float64 {
	return CosineDistanceFromDot(dot.Float64(a, b))
}

func CosineDistanceFromDot(similarity float64) float64 {
	// Float32 normalization can leave a small rounding error outside [-1, 1].
	return 1 - max(-1, min(1, similarity))
}

func L2Squared(a, b []float32) float64 {
	var distance float64
	for i := range a {
		delta := float64(a[i]) - float64(b[i])
		distance += delta * delta
	}
	return distance
}

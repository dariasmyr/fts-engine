package vecmath

import "github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/dot"

// Metric identifies a distance calculation on canonical vector components.
type Metric uint8

const (
	// These IDs are also used in the persisted vector formats.
	MetricCosine    Metric = 1
	MetricL2Squared Metric = 2
)

// Distance calculates the distance between two canonical vectors.
func Distance(metric Metric, a, b []float32) float64 {
	switch metric {
	case MetricCosine:
		return cosineDistanceFromDot(dot.Float64(a, b))
	case MetricL2Squared:
		return l2Squared(a, b)
	default:
		panic("vector: distanceValues called with an invalid Spec")
	}
}

// DistanceBatch scores the first count rows (1–4) into a zero-initialized dst.
// Unused lanes remain untouched.
func DistanceBatch(metric Metric, target []float32, rows *[4][]float32, count int, dst *[4]float64) {
	if count < 1 || count > len(rows) {
		panic("vector: invalid batch count")
	}
	switch metric {
	case MetricL2Squared:
		for i := range count {
			dst[i] = l2Squared(target, rows[i])
		}
	case MetricCosine:
		switch count {
		case 1:
			dst[0] = dot.Float64(target, rows[0])
		case 2:
			dst[0], dst[1] = dot.Batch2(target, rows[0], rows[1])
		case 3:
			dst[0], dst[1] = dot.Batch2(target, rows[0], rows[1])
			dst[2] = dot.Float64(target, rows[2])
		case 4:
			*dst = dot.Batch4(target, rows[0], rows[1], rows[2], rows[3])
		}
		for i := range count {
			dst[i] = cosineDistanceFromDot(dst[i])
		}
	default:
		panic("vector: distanceValues called with an invalid Spec")
	}
}

func cosineDistanceFromDot(similarity float64) float64 {
	// Float32 normalization can leave a small rounding error outside [-1, 1].
	return 1 - max(-1, min(1, similarity))
}

func l2Squared(a, b []float32) float64 {
	var distance float64
	for i := range a {
		delta := float64(a[i]) - float64(b[i])
		distance += delta * delta
	}
	return distance
}

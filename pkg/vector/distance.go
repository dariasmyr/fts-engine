package vector

import "github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/dot"

// float32Distances computes cosine distance to one to four unit-length rows.
// Unused results are zero.
func float32Distances(target []float32, rows ...[]float32) (out [4]float64) {
	switch len(rows) {
	case 1:
		out[0] = cosineDistance(dot.Float32(target, rows[0]))
		return out
	case 2, 3:
		out[0], out[1] = dot.Float32Batch2(target, rows[0], rows[1])
		if len(rows) == 3 {
			out[2] = dot.Float32(target, rows[2])
		}
	case 4:
		out = dot.Float32Batch4(target, rows[0], rows[1], rows[2], rows[3])
	}
	for i := range rows {
		out[i] = cosineDistance(out[i])
	}
	return out
}

// int8Distances computes cosine distances to the first count code slices (1–4)
// using their inverse norms. Unused results are zero. The caller bounds
// dimensions so each dot product fits in an int32.
func int8Distances(target int8Vector, rows *[4]int8Vector, count int) (out [4]float64) {
	var sums [4]int32
	switch count {
	case 1:
		sums[0] = dot.Int8(target.components, rows[0].components)
	case 2, 3:
		sums[0], sums[1] = dot.Int8Batch2(target.components, rows[0].components, rows[1].components)
		if count == 3 {
			sums[2] = dot.Int8(target.components, rows[2].components)
		}
	case 4:
		sums = dot.Int8Batch4(target.components, rows[0].components, rows[1].components, rows[2].components, rows[3].components)
	}
	for i := range count {
		out[i] = cosineDistance(float64(sums[i]) * float64(target.invNorm) * float64(rows[i].invNorm))
	}
	return out
}

// Rounding the normalized components or inverse norms can leave a similarity
// just outside [-1, 1].
func cosineDistance(similarity float64) float64 {
	return 1 - max(-1, min(1, similarity))
}

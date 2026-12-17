//go:build !arm64

package dot

// Int8 computes a dot product of equal-length Int8 rows. Callers must bound
// the dimensions and code magnitudes so accumulation fits in int32.
func Int8(a, b []int8) int32 {
	var sum int32
	for i, v := range a {
		sum += int32(v) * int32(b[i])
	}
	return sum
}

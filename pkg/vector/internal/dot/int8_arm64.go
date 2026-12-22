//go:build arm64 && (!go1.27 || !goexperiment.simd)

package dot

// Int8 uses independent accumulators to shorten the dependency chain.
func Int8(a, b []int8) int32 {
	b = b[:len(a)]
	var sum0, sum1, sum2, sum3 int32
	i := 0
	for ; i <= len(a)-4; i += 4 {
		sum0 += int32(a[i]) * int32(b[i])
		sum1 += int32(a[i+1]) * int32(b[i+1])
		sum2 += int32(a[i+2]) * int32(b[i+2])
		sum3 += int32(a[i+3]) * int32(b[i+3])
	}
	sum := sum0 + sum1 + sum2 + sum3
	for ; i < len(a); i++ {
		sum += int32(a[i]) * int32(b[i])
	}
	return sum
}

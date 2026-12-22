//go:build !arm64

package dot

// Int8Batch2 scores two rows in one pass over target, with the same
// length and accumulator requirements as Int8.
func Int8Batch2(target, v0, v1 []int8) (int32, int32) {
	var sum0, sum1 int32
	for i, v := range target {
		x := int32(v)
		sum0 += x * int32(v0[i])
		sum1 += x * int32(v1[i])
	}
	return sum0, sum1
}

// Int8Batch4 scores four rows in one pass over target, with the same
// length and accumulator requirements as Int8.
func Int8Batch4(target, v0, v1, v2, v3 []int8) [4]int32 {
	var sum0, sum1, sum2, sum3 int32
	for i, v := range target {
		x := int32(v)
		sum0 += x * int32(v0[i])
		sum1 += x * int32(v1[i])
		sum2 += x * int32(v2[i])
		sum3 += x * int32(v3[i])
	}
	return [4]int32{sum0, sum1, sum2, sum3}
}

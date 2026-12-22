//go:build arm64 && (!go1.27 || !goexperiment.simd)

package dot

// Accumulate even and odd components independently to shorten the dependency
// chain without requiring SIMD. Only the final component can be left over.
func Int8Batch2(target, v0, v1 []int8) (int32, int32) {
	var even0, odd0, even1, odd1 int32
	i := 0
	for ; i+1 < len(target); i += 2 {
		x, y := int32(target[i]), int32(target[i+1])
		even0 += x * int32(v0[i])
		odd0 += y * int32(v0[i+1])
		even1 += x * int32(v1[i])
		odd1 += y * int32(v1[i+1])
	}
	if i < len(target) {
		x := int32(target[i])
		even0 += x * int32(v0[i])
		even1 += x * int32(v1[i])
	}
	return even0 + odd0, even1 + odd1
}

func Int8Batch4(target, v0, v1, v2, v3 []int8) [4]int32 {
	var even0, odd0, even1, odd1, even2, odd2, even3, odd3 int32
	i := 0
	for ; i+1 < len(target); i += 2 {
		x, y := int32(target[i]), int32(target[i+1])
		even0 += x * int32(v0[i])
		odd0 += y * int32(v0[i+1])
		even1 += x * int32(v1[i])
		odd1 += y * int32(v1[i+1])
		even2 += x * int32(v2[i])
		odd2 += y * int32(v2[i+1])
		even3 += x * int32(v3[i])
		odd3 += y * int32(v3[i+1])
	}
	if i < len(target) {
		x := int32(target[i])
		even0 += x * int32(v0[i])
		even1 += x * int32(v1[i])
		even2 += x * int32(v2[i])
		even3 += x * int32(v3[i])
	}
	return [4]int32{even0 + odd0, even1 + odd1, even2 + odd2, even3 + odd3}
}

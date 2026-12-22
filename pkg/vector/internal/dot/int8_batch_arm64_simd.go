//go:build arm64 && go1.27 && goexperiment.simd

package dot

import "simd/archsimd"

func Int8Batch2(target, v0, v1 []int8) (int32, int32) {
	var sum0, sum1 archsimd.Int32x4
	i := 0
	for ; i <= len(target)-16; i += 16 {
		x := archsimd.LoadInt8x16(target[i:])
		sum0 = accumulateInt8x16(sum0, x, archsimd.LoadInt8x16(v0[i:]))
		sum1 = accumulateInt8x16(sum1, x, archsimd.LoadInt8x16(v1[i:]))
	}
	result0, result1 := sum0.ReduceSum(), sum1.ReduceSum()
	for ; i < len(target); i++ {
		x := int32(target[i])
		result0 += x * int32(v0[i])
		result1 += x * int32(v1[i])
	}
	return result0, result1
}

func Int8Batch4(target, v0, v1, v2, v3 []int8) [4]int32 {
	var sum0, sum1, sum2, sum3 archsimd.Int32x4
	i := 0
	for ; i <= len(target)-16; i += 16 {
		x := archsimd.LoadInt8x16(target[i:])
		sum0 = accumulateInt8x16(sum0, x, archsimd.LoadInt8x16(v0[i:]))
		sum1 = accumulateInt8x16(sum1, x, archsimd.LoadInt8x16(v1[i:]))
		sum2 = accumulateInt8x16(sum2, x, archsimd.LoadInt8x16(v2[i:]))
		sum3 = accumulateInt8x16(sum3, x, archsimd.LoadInt8x16(v3[i:]))
	}
	result := [4]int32{sum0.ReduceSum(), sum1.ReduceSum(), sum2.ReduceSum(), sum3.ReduceSum()}
	for ; i < len(target); i++ {
		x := int32(target[i])
		result[0] += x * int32(v0[i])
		result[1] += x * int32(v1[i])
		result[2] += x * int32(v2[i])
		result[3] += x * int32(v3[i])
	}
	return result
}

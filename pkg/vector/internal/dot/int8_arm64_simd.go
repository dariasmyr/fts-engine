//go:build arm64 && go1.27 && goexperiment.simd

package dot

import "simd/archsimd"

// accumulateInt8x16 accumulates sixteen signed byte products in four int32 lanes.
// Each product fits in int16; widen before adding, even for -128 * -128.
func accumulateInt8x16(sum archsimd.Int32x4, x, y archsimd.Int8x16) archsimd.Int32x4 {
	lo := x.MulWidenLo(y)
	hi := x.HiToLo().MulWidenLo(y.HiToLo())
	return sum.Add(lo.ExtendLo4ToInt32()).Add(lo.HiToLo().ExtendLo4ToInt32()).
		Add(hi.ExtendLo4ToInt32()).Add(hi.HiToLo().ExtendLo4ToInt32())
}

func Int8(a, b []int8) int32 {
	var sum archsimd.Int32x4
	i := 0
	for ; i <= len(a)-16; i += 16 {
		sum = accumulateInt8x16(sum, archsimd.LoadInt8x16(a[i:]), archsimd.LoadInt8x16(b[i:]))
	}
	result := sum.ReduceSum()
	for ; i < len(a); i++ {
		result += int32(a[i]) * int32(b[i])
	}
	return result
}

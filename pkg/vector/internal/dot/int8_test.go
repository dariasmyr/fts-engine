package dot

import "testing"

func TestInt8Kernels(t *testing.T) {
	for _, n := range []int{0, 1, 15, 16, 17, 31, 32, 63, 768, 769, 131071} {
		var rows [4][]int8
		target := make([]int8, n+1)[1:]
		for i := range target {
			target[i] = int8(i*31 + 17)
			if n == 131071 {
				target[i] = -128
			}
		}
		var want [4]int64
		for j := range rows {
			rows[j] = make([]int8, n+1)[1:]
			for i := range target {
				rows[j][i] = int8(i*13 + j*37)
				if j == 0 {
					rows[j][i] = -128
				}
				want[j] += int64(target[i]) * int64(rows[j][i])
			}
		}
		four := Int8Batch4(target, rows[0], rows[1], rows[2], rows[3])
		a, b := Int8Batch2(target, rows[0], rows[1])
		for j, row := range rows {
			if int64(four[j]) != want[j] || int64(Int8(target, row)) != want[j] {
				t.Fatalf("width %d lane %d: scalar=%d x4=%d, want %d", n, j, Int8(target, row), four[j], want[j])
			}
		}
		if int64(a) != want[0] || int64(b) != want[1] {
			t.Fatalf("width %d: x2=(%d,%d), want %v", n, a, b, want[:2])
		}
	}
}

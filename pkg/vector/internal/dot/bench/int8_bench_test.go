package bench

import (
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/dot"
)

func BenchmarkInt8Kernels768(b *testing.B) {
	var rows [5][768]int8
	for i := range rows {
		for j := range rows[i] {
			rows[i][j] = int8(i*37 + j*13)
		}
	}
	target, v0, v1, v2, v3 := rows[0][:], rows[1][:], rows[2][:], rows[3][:], rows[4][:]
	b.Run("one", func(b *testing.B) {
		for b.Loop() {
			dot.Int8(target, v0)
		}
	})
	b.Run("two", func(b *testing.B) {
		for b.Loop() {
			dot.Int8Batch2(target, v0, v1)
		}
	})
	b.Run("four", func(b *testing.B) {
		for b.Loop() {
			dot.Int8Batch4(target, v0, v1, v2, v3)
		}
	})
}

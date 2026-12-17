package vector

import "testing"

func TestDistanceDispatch(t *testing.T) {
	// Use exactly representable components and a non-zero tail.
	a := make([]float32, 13)
	a[12] = 1
	rows := [4][]float32{}
	for i, tail := range []float32{2, 0.5, -2, -0.5} {
		rows[i] = make([]float32, len(a))
		rows[i][12] = tail
	}
	expected := [4]float64{0, 0.5, 2, 1.5}
	for i, want := range expected {
		if got := float32Distances(a, rows[i])[0]; got != want {
			t.Fatalf("scalar lane %d = %g, want %g", i, got, want)
		}
	}
	for count := 1; count <= len(rows); count++ {
		want := expected
		clear(want[count:])
		if got := float32Distances(a, rows[:count]...); got != want {
			t.Fatalf("batch %d = %v, want %v", count, got, want)
		}
	}
}

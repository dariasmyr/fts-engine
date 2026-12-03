package vecmath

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
	for _, tc := range []struct {
		name   string
		metric Metric
		want   [4]float64
	}{
		{name: "cosine with clamp", metric: MetricCosine, want: [4]float64{0, 0.5, 2, 1.5}},
		{name: "squared l2", metric: MetricL2Squared, want: [4]float64{1, 0.25, 9, 2.25}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i, want := range tc.want {
				if got := Distance(tc.metric, a, rows[i]); got != want {
					t.Fatalf("scalar lane %d = %g, want %g", i, got, want)
				}
			}
			for count := 1; count <= len(rows); count++ {
				batch, want := rows, tc.want
				clear(batch[count:])
				clear(want[count:])
				var got [4]float64
				DistanceBatch(tc.metric, a, &batch, count, &got)
				if got != want {
					t.Fatalf("batch %d = %v, want %v", count, got, want)
				}
			}
		})
	}
}

func TestDistanceRejectsInvalidDispatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func()
	}{
		{name: "scalar metric", run: func() { Distance(0, nil, nil) }},
		{name: "batch metric", run: func() { DistanceBatch(0, nil, nil, 1, nil) }},
		{name: "empty cosine batch", run: func() { DistanceBatch(MetricCosine, nil, nil, 0, nil) }},
		{name: "oversized l2 batch", run: func() { DistanceBatch(MetricL2Squared, nil, nil, 5, nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("invalid dispatch did not panic")
				}
			}()
			tc.run()
		})
	}
}

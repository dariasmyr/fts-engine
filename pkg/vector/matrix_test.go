package vector_test

import (
	"errors"
	"math"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestMatrixDistances(t *testing.T) {
	for _, tc := range []struct {
		name string
		rep  vector.Representation
	}{
		{"default cosine", 0},
		{"compact cosine", vector.Int8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec, err := vector.NewSpec(2)
			if err != nil {
				t.Fatal(err)
			}
			want := [4]float64{2, 1, 0, 1}
			input := [][]float32{{3, 0}, {0, 4}, {-3, 0}}
			m, err := vector.NewMatrix(spec, input, tc.rep)
			if err != nil {
				t.Fatal(err)
			}
			if m.Len() != 3 || m.Spec() != spec {
				t.Fatalf("matrix len=%d spec=%v", m.Len(), m.Spec())
			}
			value, err := spec.Prepare(input[0])
			if err != nil {
				t.Fatal(err)
			}
			q := vector.NewQuery(value)
			clear(input[0])
			if allocs := testing.AllocsPerRun(100, func() {
				if _, err := m.DistanceQuery(&q, [4]vector.Ordinal{2, 1, 0, 1}, 4); err != nil {
					panic(err)
				}
			}); allocs != 0 {
				t.Fatalf("repeated DistanceQuery: %g allocations", allocs)
			}
			if _, err := m.DistanceRows(3, [4]vector.Ordinal{}, 1); !errors.Is(err, vector.ErrOrdinalOutOfRange) {
				t.Fatal(err)
			}
			if allocs := testing.AllocsPerRun(100, func() {
				_, err := m.DistanceRows(0, [4]vector.Ordinal{2, 1, 0, 1}, 4)
				if err != nil {
					panic(err)
				}
			}); allocs != 0 {
				t.Fatalf("DistanceRows: %g allocations", allocs)
			}
			for count := 1; count <= 4; count++ {
				ids := [4]vector.Ordinal{2, 1, 0, 1}
				for i := count; i < 4; i++ {
					ids[i] = math.MaxUint32
				}
				rows, err := m.DistanceRows(0, ids, count)
				if err != nil {
					t.Fatal(err)
				}
				query, err := m.DistanceQuery(&q, ids, count)
				if err != nil {
					t.Fatal(err)
				}
				if rows != query {
					t.Fatalf("width %d: rows=%v query=%v", count, rows, query)
				}
				for i, d := range rows {
					if i >= count {
						if d != 0 {
							t.Fatalf("unused lane %d = %g", i, d)
						}
						continue
					}
					single, err := m.DistanceRows(0, [4]vector.Ordinal{ids[i]}, 1)
					if err != nil || single[0] != d {
						t.Fatalf("row scalar=%g batch=%g err=%v", single, d, err)
					}
					single, err = m.DistanceQuery(&q, [4]vector.Ordinal{ids[i]}, 1)
					if err != nil || single[0] != d || math.Abs(d-want[i]) > 1e-6 {
						t.Fatalf("lane %d: scalar=%g batch=%g want=%g err=%v", i, single, d, want[i], err)
					}
				}
			}
			invalid := [4]vector.Ordinal{0, 3}
			if ds, err := m.DistanceQuery(&q, invalid, 2); !errors.Is(err, vector.ErrOrdinalOutOfRange) || ds != ([4]float64{}) {
				t.Fatalf("invalid query batch: %v, %v", ds, err)
			}
			if ds, err := m.DistanceRows(0, invalid, 2); !errors.Is(err, vector.ErrOrdinalOutOfRange) || ds != ([4]float64{}) {
				t.Fatalf("invalid row batch: %v, %v", ds, err)
			}
			for _, count := range []int{0, 5} {
				if ds, err := m.DistanceQuery(&q, [4]vector.Ordinal{}, count); err == nil || ds != ([4]float64{}) {
					t.Fatalf("DistanceQuery(count=%d): %v, %v", count, ds, err)
				}
				if ds, err := m.DistanceRows(0, [4]vector.Ordinal{}, count); err == nil || ds != ([4]float64{}) {
					t.Fatalf("DistanceRows(count=%d): %v, %v", count, ds, err)
				}
			}
			if _, err := m.DistanceQuery(&vector.Query{}, [4]vector.Ordinal{}, 1); !errors.Is(err, vector.ErrDimensionMismatch) {
				t.Fatal(err)
			}
		})
	}
}

func TestNewMatrixRejectsInvalidInput(t *testing.T) {
	spec, _ := vector.NewSpec(2)
	for _, rep := range []vector.Representation{vector.Float32, vector.Int8} {
		m, err := vector.NewMatrix(spec, [][]float32{{0, 1}, {0, 0}}, rep)
		if m != nil || !errors.Is(err, vector.ErrZeroNorm) {
			t.Fatalf("representation %d: %v, %v", rep, m, err)
		}
	}
	if m, err := vector.NewMatrix(spec, nil, 99); err == nil || m != nil {
		t.Fatalf("unknown representation: %v, %v", m, err)
	}
}

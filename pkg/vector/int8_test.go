package vector

import (
	"errors"
	"math"
	"slices"
	"testing"
)

func TestInt8PrototypeFixture(t *testing.T) {
	// Generated with compactRows.encode and compactRows.RowBatch from
	// benchmarks/scalar-baseline/compact.go, padding the four lanes to 768
	// with zeros and applying Spec.PrepareInto before encoding. The half-step
	// in the first row is sensitive to rounding the prepared components.
	input := [][]float32{{1, .5, -.5, 0}, {-1, 0, .5, -.25}, {0, 1, -1, 0}}
	spec, err := NewSpec(4)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := NewInt8Matrix(spec, input)
	if err != nil {
		t.Fatal(err)
	}
	// Commit and compaction supply prepared values; a streaming reader can
	// reuse one Float32 row as soon as the encoder returns.
	scratch := make([]float32, spec.Dimensions())
	streamed, err := NewInt8MatrixFromVectors(spec, len(input), func(yield func(Vector, error) bool) {
		for _, raw := range input {
			if !yield(spec.PrepareInto(scratch, raw)) {
				return
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	clear(scratch)
	if !slices.Equal(streamed.components, rows.components) || !slices.Equal(streamed.invNorms, rows.invNorms) {
		t.Fatal("prepared row stream differs from raw row encoding")
	}
	wantComponents := []int8{127, 63, -63, 0, -127, 0, 64, -32, 0, 127, -127, 0}
	if !slices.Equal(rows.components, wantComponents) {
		t.Fatalf("components = %v, want %v", rows.components, wantComponents)
	}
	for i, bits := range []uint32{0x3bd338cf, 0x3be0cabb, 0x3bb671d7} {
		if got := math.Float32bits(rows.invNorms[i]); got != bits {
			t.Fatalf("row %d invNorm = %x, want %x", i, got, bits)
		}
	}
	value, err := spec.Prepare(input[0])
	if err != nil {
		t.Fatal(err)
	}
	query := NewQuery(value)
	want := [4]uint64{0x3fdb3e8b3fcca4dc, 0, 0x3ffe43ac1cdfe4f8, 0x3fdb3e8b3fcca4dc}
	for _, score := range []func([4]Ordinal, int) ([4]float64, error){
		func(ids [4]Ordinal, n int) ([4]float64, error) { return rows.DistanceRows(0, ids, n) },
		func(ids [4]Ordinal, n int) ([4]float64, error) { return rows.DistanceQuery(&query, ids, n) },
	} {
		for count := 1; count <= 4; count++ {
			ord := [4]Ordinal{2, 0, 1, 2}
			for i := count; i < 4; i++ {
				ord[i] = math.MaxUint32
			}
			got, err := score(ord, count)
			if err != nil {
				t.Fatal(err)
			}
			for i, v := range got {
				expected := uint64(0)
				if i < count {
					expected = want[i]
				}
				if math.Float64bits(v) != expected {
					t.Fatalf("width %d lane %d = %x, want %x", count, i, math.Float64bits(v), expected)
				}
			}
		}
	}
}

func TestInt8DimensionLimit(t *testing.T) {
	spec, _ := NewSpec(MaxInt8Dimensions)
	positive, negative := make([]float32, MaxInt8Dimensions), make([]float32, MaxInt8Dimensions)
	for i := range positive {
		positive[i], negative[i] = 1, -1
	}
	rows, err := NewInt8Matrix(spec, [][]float32{positive, negative})
	if err != nil {
		t.Fatal(err)
	}
	got, err := rows.DistanceRows(0, [4]Ordinal{0, 1, 1, 0}, 4)
	if err != nil || got[0] > 1e-6 || got[1] < 2-1e-6 || got[2] != got[1] || got[3] != got[0] {
		t.Fatalf("boundary distances = %v, %v", got, err)
	}
	wide, _ := NewSpec(MaxInt8Dimensions + 1)
	if _, err := NewInt8Matrix(wide, nil); !errors.Is(err, ErrInvalidDimensions) {
		t.Fatalf("wide: %v", err)
	}
}

func TestInt8Validation(t *testing.T) {
	spec, _ := NewSpec(1)
	for _, tc := range []struct {
		name  string
		value float32
		want  error
	}{
		{"zero", 0, ErrZeroNorm}, {"nan", float32(math.NaN()), ErrNonFinite}, {"inf", float32(math.Inf(-1)), ErrNonFinite},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := NewInt8Matrix(spec, [][]float32{{tc.value}})
			if rows != nil || !errors.Is(err, tc.want) {
				t.Fatalf("New = %v, %v", rows, err)
			}
		})
	}
	rows, err := NewInt8Matrix(spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rows.DistanceRows(0, [4]Ordinal{}, 1); !errors.Is(err, ErrOrdinalOutOfRange) {
		t.Fatal(err)
	}
	q := Query{}
	if _, err = rows.DistanceQuery(&q, [4]Ordinal{}, 1); !errors.Is(err, ErrDimensionMismatch) {
		t.Fatal(err)
	}
	v, _ := spec.Prepare([]float32{1})
	q = NewQuery(v)
	for _, count := range []int{-1, 0, 5} {
		if _, err = rows.DistanceQuery(&q, [4]Ordinal{}, count); err == nil {
			t.Fatalf("accepted count %d", count)
		}
	}
	if _, err = rows.DistanceQuery(&q, [4]Ordinal{}, 1); !errors.Is(err, ErrOrdinalOutOfRange) {
		t.Fatal(err)
	}
}

package store_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

func TestMutableRejectsIncompatibleValue(t *testing.T) {
	mutable, err := store.NewMutable(2, vector.MetricCosine, 2)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := vector.NewSpec(2, vector.MetricL2Squared)
	if err != nil {
		t.Fatal(err)
	}

	value, err := spec.Prepare([]float32{1, 0})
	if err != nil {
		t.Fatal(err)
	}
	if err := mutable.Append(value); !errors.Is(err, vector.ErrDimensionMismatch) || mutable.Len() != 0 {
		t.Fatalf("Append with incompatible spec: err=%v, len=%d", err, mutable.Len())
	}
}

func TestMutableAppendsValuesAndRows(t *testing.T) {
	spec, err := vector.NewSpec(2, vector.MetricCosine)
	if err != nil {
		t.Fatal(err)
	}
	value, err := spec.Prepare([]float32{3, 4})
	if err != nil {
		t.Fatal(err)
	}
	mutable, err := store.NewMutable(2, vector.MetricCosine, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := mutable.Append(value); err != nil {
		t.Fatal(err)
	}
	rows, err := mutable.Seal()
	if err != nil {
		t.Fatal(err)
	}

	dest, err := store.NewMutable(2, vector.MetricCosine, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := dest.AppendRow(rows, 0); err != nil {
		t.Fatal(err)
	}
	copied, err := dest.Seal()
	if err != nil {
		t.Fatal(err)
	}
	row := make([]float32, 2)
	if err := copied.ReadInto(t.Context(), 0, row); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(row, []float32{0.6, 0.8}) {
		t.Fatalf("copied row = %v, want [0.6 0.8]", row)
	}
}

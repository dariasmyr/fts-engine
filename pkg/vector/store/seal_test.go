package store

import (
	"errors"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestSealTransfersBackingStorage(t *testing.T) {
	m, err := NewMutable(2, vector.MetricL2Squared, 4)
	if err != nil {
		t.Fatal(err)
	}
	v, err := m.state.spec.Prepare([]float32{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Append(v); err != nil {
		t.Fatal(err)
	}
	first := &m.state.values[0]
	dense, err := m.Seal()
	if err != nil {
		t.Fatal(err)
	}
	if &dense.values[0] != first || cap(dense.values) != len(dense.values) || m.state.values != nil {
		t.Fatal("Seal did not transfer exclusive ownership of the appended rows")
	}
	if err := m.Append(v); !errors.Is(err, ErrSealed) {
		t.Fatalf("Append after Seal = %v", err)
	}
}

func TestMutableCopiesShareRowsAndSeal(t *testing.T) {
	m, err := NewMutable(2, vector.MetricL2Squared, 4)
	if err != nil {
		t.Fatal(err)
	}
	alias := *m
	v, err := m.state.spec.Prepare([]float32{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Append(v); err != nil {
		t.Fatal(err)
	}
	if alias.Len() != 1 {
		t.Fatalf("copy sees %d rows, want 1", alias.Len())
	}
	dense, err := alias.Seal()
	if err != nil {
		t.Fatal(err)
	}
	for _, handle := range []*Mutable{m, &alias} {
		if err := handle.Append(v); !errors.Is(err, ErrSealed) {
			t.Fatalf("Append after Seal = %v", err)
		}
		if _, err := handle.Seal(); !errors.Is(err, ErrSealed) {
			t.Fatalf("second Seal = %v", err)
		}
	}
	row := make([]float32, 2)
	if err := dense.ReadInto(t.Context(), 0, row); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(row, []float32{1, 2}) {
		t.Fatalf("sealed row = %v, want [1 2]", row)
	}
}

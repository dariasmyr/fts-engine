package index

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func TestVisitBudgetPlanMatchRoundRobin(t *testing.T) {
	rng := rand.New(rand.NewSource(711))
	for trial := range 4000 {
		q := rng.Intn(8)
		caps := make([]int, rng.Intn(10))
		for j := range caps {
			caps[j] = rng.Intn(9)
		}
		budget := rng.Intn(300)
		got, err := planVisitBudget(t.Context(), q, caps, budget)
		if err != nil {
			t.Fatal(err)
		}
		// Slow independent oracle: distribute one visit per unsaturated task
		// on every diagonal sweep, stopping at the first exhausted budget.
		want := make([]int, q*len(caps))
		remaining := budget
		for remaining > 0 {
			spent := 0
			for round := range caps {
				for i := range q {
					j := (round + i) % len(caps)
					pos := i*len(caps) + j
					if remaining > 0 && want[pos] < caps[j] {
						want[pos]++
						remaining--
						spent++
					}
				}
			}
			if spent == 0 {
				break
			}
		}
		for i := range q {
			for j := range caps {
				if got.limitFor(i, j, q, caps) != want[i*len(caps)+j] {
					t.Fatalf("trial=%d q=%d caps=%v budget=%d task=(%d,%d)", trial, q, caps, budget, i, j)
				}
			}
		}
	}
}

func TestWaterFillVisitBudget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		capacities []int
		budget     int
		want       []int
	}{
		{
			name: "no tasks",
		},
		{
			name:       "zero budget",
			capacities: []int{5, 5, 5},
			want:       []int{0, 0, 0},
		},
		{
			name:       "remainder follows task order",
			capacities: []int{5, 5, 5},
			budget:     4,
			want:       []int{2, 1, 1},
		},
		{
			name:       "small task capacity is redistributed",
			capacities: []int{1, 3, 5},
			budget:     6,
			want:       []int{1, 3, 2},
		},
		{
			name:       "zero capacity is skipped",
			capacities: []int{0, 2, 2},
			budget:     3,
			want:       []int{0, 2, 1},
		},
		{
			name:       "budget above total capacity saturates tasks",
			capacities: []int{1, 3, 5},
			budget:     20,
			want:       []int{1, 3, 5},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plan, err := planVisitBudget(context.Background(), 1, tt.capacities, tt.budget)
			got := make([]int, len(tt.capacities))
			for j := range got {
				got[j] = plan.limitFor(0, j, 1, tt.capacities)
			}
			if err != nil {
				t.Fatalf("planVisitBudget() error = %v", err)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("planVisitBudget() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestWaterFillVisitBudgetChecksContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := planVisitBudget(ctx, 1, []int{1, 2, 3}, 3)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("planVisitBudget() error = %v, want %v", err, context.Canceled)
	}
}

func TestPlanVisitBudgetUsesDiagonalRemainderOrder(t *testing.T) {
	t.Parallel()

	got, err := planVisitBudget(context.Background(), 2, []int{5, 5, 5}, 4)
	if err != nil {
		t.Fatalf("planVisitBudget() error = %v", err)
	}
	want := [][]int{
		{1, 1, 0},
		{0, 1, 1},
	}
	for i, row := range want {
		for j, w := range row {
			if got.limitFor(i, j, 2, []int{5, 5, 5}) != w {
				t.Fatalf("wrong diagonal share at %d,%d", i, j)
			}
		}
	}
}

func TestVisitBudgetPlanExtremeSizes(t *testing.T) {
	if _, err := planVisitBudget(t.Context(), math.MaxInt, []int{1, 1}, 1); !errors.Is(err, ErrInvalidQueryConfig) {
		t.Fatalf("overflow: %v", err)
	}
	caps := []int{math.MaxInt, math.MaxInt}
	plan, err := planVisitBudget(t.Context(), 1, caps, math.MaxInt)
	if err != nil {
		t.Fatal(err)
	}
	if plan.limitFor(0, 0, 1, caps) != math.MaxInt/2+1 || plan.limitFor(0, 1, 1, caps) != math.MaxInt/2 {
		t.Fatalf("incorrect shares: %+v", plan)
	}
}

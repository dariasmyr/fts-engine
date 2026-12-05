package index

import (
	"context"
	"math"
	"slices"

	"github.com/dariasmyr/fts-engine/v2/internal/contextcheck"
)

// Every task gets min(capacity, level). Unsaturated tasks in the first
// extraPrefix positions of the diagonal task order get one additional visit.
type visitBudgetPlan struct {
	level, extraPrefix int
}

func (v visitBudgetPlan) limitFor(query, segment, queries int, capacities []int) int {
	capacity := capacities[segment]
	if capacity <= v.level {
		return capacity
	}
	if v.extraPrefix != 0 {
		round := segment - query%len(capacities)
		if round < 0 {
			round += len(capacities)
		}
		if round*queries+query < v.extraPrefix {
			return v.level + 1
		}
	}
	return v.level
}

func planVisitBudget(ctx context.Context, queries int, capacities []int, budget int) (visitBudgetPlan, error) {
	if err := ctx.Err(); err != nil {
		return visitBudgetPlan{}, err
	}
	if queries < 0 || budget < 0 || len(capacities) > 0 && queries > math.MaxInt/len(capacities) {
		return visitBudgetPlan{}, ErrInvalidQueryConfig
	}
	if len(capacities) == 0 || queries == 0 || budget == 0 {
		return visitBudgetPlan{}, nil
	}
	if len(capacities) == 1 && queries == 1 {
		return visitBudgetPlan{level: min(budget, capacities[0])}, nil
	}
	// Each capacity occurs once per query. Test saturation by subtraction,
	// without multiplying queries by the (possibly overflowing) sum.
	perQuery := budget / queries
	saturated := true
	for i, c := range capacities {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return visitBudgetPlan{}, err
		}
		if c > perQuery {
			saturated = false
			break
		}
		perQuery -= c
	}
	if saturated {
		return visitBudgetPlan{level: math.MaxInt}, nil
	}
	sorted := slices.Clone(capacities)
	slices.Sort(sorted)
	if err := ctx.Err(); err != nil {
		return visitBudgetPlan{}, err
	}
	level, remaining := 0, budget
	for i, c := range sorted {
		if err := contextcheck.PeriodicError(ctx, i); err != nil {
			return visitBudgetPlan{}, err
		}
		tasks := (len(sorted) - i) * queries
		delta := c - level
		if delta > remaining/tasks {
			level += remaining / tasks
			remaining %= tasks
			break
		}
		remaining -= delta * tasks
		level = c
	}
	plan := visitBudgetPlan{level: level}
	if remaining == 0 {
		return plan, nil
	}
	// Find where the indivisible remainder ends. Within each round the
	// segment rotates by one per query; no Q×S array is needed.
	for round := range capacities {
		segment := round
		for query := range queries {
			pos := round*queries + query
			if err := contextcheck.PeriodicError(ctx, pos); err != nil {
				return visitBudgetPlan{}, err
			}
			if capacities[segment] > level {
				remaining--
				if remaining == 0 {
					plan.extraPrefix = pos + 1
					return plan, nil
				}
			}
			segment++
			if segment == len(capacities) {
				segment = 0
			}
		}
	}
	return visitBudgetPlan{}, ErrInternalState
}

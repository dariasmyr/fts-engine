package semantic

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func (v *IndexView) validateSearchLimits(ctx context.Context, maxResultCount int, config QueryConfig) error {
	if ctx == nil {
		return vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := config.Validate(); err != nil {
		return err
	}
	if maxResultCount <= 0 || maxResultCount > v.searchLimits.MaxResults {
		return fmt.Errorf("%w: result count %d, max %d", ErrInvalidQueryConfig, maxResultCount, v.searchLimits.MaxResults)
	}
	candidateBudget, err := resolveCandidateBudget(config.CandidateChunks, v.searchLimits.MaxCandidateChunks)
	if err != nil {
		return err
	}
	configuredEfSearch := resolveEfSearch(config.EfSearch, v.searchConfig)
	requiredEfSearch := max(candidateBudget, configuredEfSearch)
	if requiredEfSearch > v.searchLimits.MaxEfSearch {
		return fmt.Errorf(
			"%w: required ef search %d (configured %d, candidate chunks %d), max %d",
			ErrInvalidQueryConfig,
			requiredEfSearch,
			configuredEfSearch,
			candidateBudget,
			v.searchLimits.MaxEfSearch,
		)
	}
	if config.VisitLimit > v.searchLimits.MaxVisitLimit {
		return fmt.Errorf(
			"%w: visit limit %d, max %d",
			ErrInvalidQueryConfig,
			config.VisitLimit,
			v.searchLimits.MaxVisitLimit,
		)
	}
	return nil
}

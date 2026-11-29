// Package exact provides exhaustive nearest-neighbor search for vector
// benchmarks.
package exact

import (
	"context"
	"errors"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

var (
	ErrInvalidOptions     = errors.New("vectorsearch/exact: invalid search options")
	ErrInvalidK           = errors.New("vectorsearch/exact: invalid k")
	ErrFilterSizeMismatch = errors.New("vectorsearch/exact: result filter size mismatch")
)

const (
	TerminationComplete   = "complete"
	TerminationVisitLimit = "visit_limit"
)

type Options struct {
	VisitLimit   int
	ResultFilter ResultFilter
}

type ResultFilter interface {
	Allows(vector.Ordinal) bool
	AllowedOrdinalCount() int
	TotalOrdinalCount() uint32
}

type Stats struct {
	VisitedNodes         int
	DistanceComputations int
	RejectedNodes        int
	Termination          string
}

type Result struct {
	Hits       []vector.Hit
	Stats      Stats
	Incomplete bool
}

// Searcher finds nearest vectors by scanning every eligible row in an immutable
// canonical vector matrix. It is a correctness baseline for approximate search.
type Searcher struct {
	store *matrix.Matrix
	spec  vector.Spec
	maxK  int
}

// New prepares and copies the complete vector set into an immutable Searcher.
func New(vectors [][]float32, dimensions int, metric vector.Metric, maxK int) (*Searcher, error) {
	store, err := matrix.NewMatrix(dimensions, metric, vectors)
	if err != nil {
		return nil, err
	}
	return NewFromMatrix(store, maxK)
}

// NewFromMatrix constructs a Searcher over an immutable in-memory matrix.
func NewFromMatrix(store *matrix.Matrix, maxK int) (*Searcher, error) {
	if store == nil {
		return nil, ErrInvalidOptions
	}
	if maxK <= 0 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidK, maxK)
	}
	spec := store.Spec()
	if spec.Dimensions() <= 0 {
		return nil, ErrInvalidOptions
	}
	return &Searcher{store: store, spec: spec, maxK: maxK}, nil
}

// Search returns the exact nearest vectors in distance and ordinal order.
func (s *Searcher) Search(ctx context.Context, query []float32, k int, options Options) (Result, error) {
	if ctx == nil {
		return Result{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if k <= 0 || k > s.maxK {
		return Result{}, fmt.Errorf("%w: got %d, max %d", ErrInvalidK, k, s.maxK)
	}
	if options.VisitLimit < 0 {
		return Result{}, ErrInvalidOptions
	}
	queryValue, err := s.spec.Prepare(query)
	if err != nil {
		return Result{}, err
	}
	allowedCount, err := allowedCount(s.store.Len(), options.ResultFilter)
	if err != nil {
		return Result{}, err
	}

	topK := newTopK(min(k, allowedCount))
	stats := Stats{Termination: TerminationComplete}
	incomplete := false
	for row := range s.store.Len() {
		if options.VisitLimit > 0 && stats.VisitedNodes >= options.VisitLimit {
			stats.Termination = TerminationVisitLimit
			incomplete = true
			break
		}
		if err := periodicContextError(ctx, row); err != nil {
			return Result{}, err
		}
		stats.VisitedNodes++
		ordinal := vector.Ordinal(row)
		if options.ResultFilter != nil && !options.ResultFilter.Allows(ordinal) {
			stats.RejectedNodes++
			continue
		}
		distance, err := s.store.Distance(queryValue, ordinal)
		if err != nil {
			return Result{}, err
		}
		stats.DistanceComputations++
		topK.add(vector.Hit{Ordinal: ordinal, Distance: distance})
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	return Result{Hits: topK.results(), Stats: stats, Incomplete: incomplete}, nil
}

// Len returns the number of vectors searched.
func (s *Searcher) Len() int { return s.store.Len() }

// Store returns the immutable matrix used by exhaustive search.
func (s *Searcher) Store() *matrix.Matrix { return s.store }

func allowedCount(rowCount int, filter ResultFilter) (int, error) {
	if filter == nil {
		return rowCount, nil
	}
	if uint64(filter.TotalOrdinalCount()) != uint64(rowCount) {
		return 0, fmt.Errorf("%w: got %d, want %d", ErrFilterSizeMismatch, filter.TotalOrdinalCount(), rowCount)
	}
	allowed := filter.AllowedOrdinalCount()
	if allowed < 0 || allowed > rowCount {
		return 0, ErrInvalidOptions
	}
	return allowed, nil
}

const contextCheckInterval = 256

func periodicContextError(ctx context.Context, iteration int) error {
	if (iteration+1)%contextCheckInterval == 0 {
		return ctx.Err()
	}
	return nil
}

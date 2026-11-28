package semantic

import (
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

const defaultMaxSegments = 16

// IndexConfig is the complete frozen contract of an Index.
type IndexConfig struct {
	Dimensions  int
	Metric      vector.Metric
	Build       hnsw.BuildConfig
	Operational OperationalLimits
}

// OperationalLimits groups the frozen capacity, ingestion, and search policy.
type OperationalLimits struct {
	Capacity       CapacityLimits
	Ingestion      IngestionLimits
	Search         SearchLimits
	SearchDefaults hnsw.SearchConfig
}

// CapacityLimits bounds physical and visible index storage.
type CapacityLimits struct {
	MaxLiveVectors  int
	MaxStaleVectors int
	MaxSegments     int
}

// IngestionLimits bounds one document mutation.
type IngestionLimits struct {
	MaxChunksPerDocument int
}

// SearchLimits bounds request-local search budgets and result shape.
type SearchLimits struct {
	MaxResults         int
	MaxCandidateChunks int
	MaxChunksPerResult int
	MaxQueryChunks     int
	MaxEfSearch        int
	MaxVisitLimit      int
}

// Validate checks whether c can be normalized into a valid index contract.
func (c IndexConfig) Validate() error { _, err := c.normalized(); return err }

// NormalizeForNew applies defaults and returns a canonical config for a new Index.
func (c IndexConfig) NormalizeForNew() (IndexConfig, error) { return c.normalized() }

// ValidateCanonical checks that a persisted config is valid without applying defaults.
func (c IndexConfig) ValidateCanonical() error { return c.validateCanonical() }

func (c IndexConfig) normalized() (IndexConfig, error) {
	capacity := &c.Operational.Capacity
	search := &c.Operational.Search
	defaults := &c.Operational.SearchDefaults
	if capacity.MaxStaleVectors == 0 {
		capacity.MaxStaleVectors = capacity.MaxLiveVectors
	}
	if capacity.MaxSegments == 0 {
		capacity.MaxSegments = defaultMaxSegments
	}
	if c.Build.MaxNeighbors == 0 {
		c.Build.MaxNeighbors = 16
	}
	if c.Build.EfConstruction == 0 {
		c.Build.EfConstruction = max(64, c.Build.MaxNeighbors)
	}
	if defaults.EfSearch == 0 {
		defaults.EfSearch = max(search.MaxResults, min(search.MaxCandidateChunks, 64))
		if search.MaxEfSearch > 0 {
			defaults.EfSearch = min(defaults.EfSearch, search.MaxEfSearch)
		}
	}
	if defaults.VisitLimit == 0 {
		defaults.VisitLimit = capacity.MaxLiveVectors
		if search.MaxVisitLimit > 0 {
			defaults.VisitLimit = min(defaults.VisitLimit, search.MaxVisitLimit)
		}
	}
	if search.MaxQueryChunks == 0 {
		search.MaxQueryChunks = c.Operational.Ingestion.MaxChunksPerDocument
	}
	if search.MaxEfSearch == 0 {
		search.MaxEfSearch = max(search.MaxCandidateChunks, defaults.EfSearch)
	}
	if search.MaxVisitLimit == 0 {
		search.MaxVisitLimit = capacity.MaxLiveVectors
	}
	if err := c.validateCanonical(); err != nil {
		return IndexConfig{}, err
	}
	return c, nil
}

func (c IndexConfig) validateCanonical() error {
	capacity := c.Operational.Capacity
	ingestion := c.Operational.Ingestion
	search := c.Operational.Search
	defaults := c.Operational.SearchDefaults

	values := [...]int{
		c.Dimensions,
		capacity.MaxLiveVectors,
		capacity.MaxStaleVectors,
		capacity.MaxSegments,
		ingestion.MaxChunksPerDocument,
		search.MaxResults,
		search.MaxCandidateChunks,
		search.MaxChunksPerResult,
		search.MaxQueryChunks,
		search.MaxEfSearch,
		search.MaxVisitLimit,
		c.Build.MaxNeighbors,
		c.Build.EfConstruction,
		defaults.EfSearch,
		defaults.VisitLimit,
	}
	for _, value := range values {
		if value <= 0 || uint64(value) > math.MaxUint32 {
			return ErrInvalidConfig
		}
	}
	if !c.Metric.Valid() || ingestion.MaxChunksPerDocument > capacity.MaxLiveVectors ||
		search.MaxCandidateChunks < search.MaxResults ||
		search.MaxCandidateChunks > capacity.MaxLiveVectors ||
		search.MaxChunksPerResult > ingestion.MaxChunksPerDocument ||
		min(defaultCandidateChunks, search.MaxCandidateChunks) > search.MaxEfSearch ||
		defaults.EfSearch > search.MaxEfSearch || defaults.VisitLimit > search.MaxVisitLimit {
		return ErrInvalidConfig
	}
	if err := c.hnswConfig().Validate(); err != nil {
		return ErrInvalidConfig
	}
	maxInt := int(^uint(0) >> 1)
	if capacity.MaxLiveVectors > maxInt-capacity.MaxStaleVectors ||
		!validVectorCapacity(c.Dimensions, capacity.MaxLiveVectors+capacity.MaxStaleVectors) {
		return ErrInvalidConfig
	}
	return nil
}

func (c IndexConfig) hnswConfig() hnsw.Config {
	return hnsw.Config{Build: c.Build, Search: c.Operational.SearchDefaults}
}

func validVectorCapacity(dimensions, maxVectors int) bool {
	if dimensions <= 0 || maxVectors <= 0 {
		return false
	}
	d, n := uint64(dimensions), uint64(maxVectors)
	return d <= math.MaxUint64/4 && n <= (math.MaxUint64-128)/(d*4)
}

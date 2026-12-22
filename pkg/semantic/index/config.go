package index

import (
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

const defaultMaxSegments = 16

// Config is the complete frozen contract of an Index.
type Config struct {
	Representation vector.Representation
	Dimensions     int
	Build          hnsw.BuildConfig
	Operational    OperationalLimits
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

// SearchLimits bounds request-local search budgets.
type SearchLimits struct {
	// MaxQueryChunks caps the number of vectors in one query.
	MaxQueryChunks int
	// MaxEfSearch caps the beam width per query vector and segment.
	MaxEfSearch int
	// MaxVisitLimit caps the visit budget for the entire query.
	MaxVisitLimit int
}

// Validate checks whether c can be normalized into a valid index contract.
func (c Config) Validate() error {
	_, err := c.NormalizeForNew()
	return err
}

// NormalizeForNew applies defaults and returns a canonical config for a new Index.
func (c Config) NormalizeForNew() (Config, error) {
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
		c.Build.EfConstruction = max(128, c.Build.MaxNeighbors)
	}
	if search.MaxEfSearch == 0 {
		search.MaxEfSearch = max(200, defaults.EfSearch)
	}
	if defaults.EfSearch == 0 {
		defaults.EfSearch = min(96, search.MaxEfSearch)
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
	if search.MaxVisitLimit == 0 {
		search.MaxVisitLimit = capacity.MaxLiveVectors
	}
	if err := c.ValidateCanonical(); err != nil {
		return Config{}, err
	}
	return c, nil
}

// ValidateCanonical checks that a persisted config is valid without applying defaults.
func (c Config) ValidateCanonical() error {
	switch c.Representation {
	case vector.Float32:
	case vector.Int8:
		if c.Dimensions > vector.MaxInt8Dimensions {
			return fmt.Errorf("%w: Int8 dimensions %d exceed %d", ErrInvalidConfig, c.Dimensions, vector.MaxInt8Dimensions)
		}
	default:
		return fmt.Errorf("%w: unknown vector representation %d", ErrInvalidConfig, c.Representation)
	}
	capacity := c.Operational.Capacity
	ingestion := c.Operational.Ingestion
	search := c.Operational.Search
	defaults := c.Operational.SearchDefaults

	if err := c.hnswConfig().Validate(); err != nil {
		return classifiedError{ErrInvalidConfig, err}
	}
	for _, field := range [...]struct {
		name  string
		value int
	}{
		{"Dimensions", c.Dimensions},
		{"MaxLiveVectors", capacity.MaxLiveVectors},
		{"MaxStaleVectors", capacity.MaxStaleVectors},
		{"MaxSegments", capacity.MaxSegments},
		{"MaxChunksPerDocument", ingestion.MaxChunksPerDocument},
		{"MaxQueryChunks", search.MaxQueryChunks},
		{"MaxEfSearch", search.MaxEfSearch},
		{"MaxVisitLimit", search.MaxVisitLimit},
		{"EfSearch", defaults.EfSearch},
		{"VisitLimit", defaults.VisitLimit},
	} {
		if field.value <= 0 || uint64(field.value) > math.MaxUint32 {
			return fmt.Errorf("%w: %s=%d must be a positive uint32", ErrInvalidConfig, field.name, field.value)
		}
	}
	switch {
	case ingestion.MaxChunksPerDocument > capacity.MaxLiveVectors:
		return fmt.Errorf("%w: MaxChunksPerDocument=%d exceeds MaxLiveVectors=%d", ErrInvalidConfig, ingestion.MaxChunksPerDocument, capacity.MaxLiveVectors)
	case defaults.EfSearch > search.MaxEfSearch:
		return fmt.Errorf("%w: EfSearch=%d exceeds MaxEfSearch=%d", ErrInvalidConfig, defaults.EfSearch, search.MaxEfSearch)
	case defaults.VisitLimit > search.MaxVisitLimit:
		return fmt.Errorf("%w: VisitLimit=%d exceeds MaxVisitLimit=%d", ErrInvalidConfig, defaults.VisitLimit, search.MaxVisitLimit)
	}
	if capacity.MaxLiveVectors > math.MaxInt-capacity.MaxStaleVectors ||
		!validVectorCapacity(c.Dimensions, capacity.MaxLiveVectors+capacity.MaxStaleVectors) {
		return fmt.Errorf("%w: vector storage overflows for Dimensions=%d, MaxLiveVectors=%d, MaxStaleVectors=%d",
			ErrInvalidConfig, c.Dimensions, capacity.MaxLiveVectors, capacity.MaxStaleVectors)
	}
	return nil
}

func (c Config) hnswConfig() hnsw.Config {
	return hnsw.Config{Build: c.Build, Search: c.Operational.SearchDefaults}
}

func validVectorCapacity(dimensions, maxVectors int) bool {
	if dimensions <= 0 || maxVectors <= 0 {
		return false
	}
	d, n := uint64(dimensions), uint64(maxVectors)
	return d <= math.MaxUint64/4 && n <= (math.MaxUint64-128)/(d*4)
}

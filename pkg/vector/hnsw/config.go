package hnsw

import (
	"errors"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/hnswgraph"
)

const (
	maxLevelLimit         = 63
	maxSupportedNeighbors = 1024
	maxEfConstruction     = 1_000_000

	buildVersion          uint32 = 4
	levelGeneratorVersion uint32 = 1
)

var ErrInvalidConfig = errors.New("vector/hnsw: invalid configuration")

// Config is the complete static HNSW configuration.
type Config struct {
	Build  BuildConfig
	Search SearchConfig
}

// Validate checks the complete static HNSW configuration.
func (c Config) Validate() error {
	if err := c.Build.Validate(); err != nil {
		return err
	}
	return c.Search.Validate()
}

// BuildConfig controls only HNSW graph construction.
// It affects the resulting graph.
type BuildConfig struct {
	MaxNeighbors   int
	EfConstruction int
	Seed           uint64
}

// Validate checks whether the graph construction configuration is supported by
// the HNSW implementation.
func (c BuildConfig) Validate() error {
	if c.MaxNeighbors < 2 || c.MaxNeighbors > maxSupportedNeighbors {
		return fmt.Errorf("%w: MaxNeighbors=%d (2..%d)", ErrInvalidConfig, c.MaxNeighbors, maxSupportedNeighbors)
	}
	if c.EfConstruction < c.MaxNeighbors || c.EfConstruction > maxEfConstruction {
		return fmt.Errorf("%w: EfConstruction=%d (min MaxNeighbors=%d, max %d)", ErrInvalidConfig, c.EfConstruction, c.MaxNeighbors, maxEfConstruction)
	}
	return nil
}

func (c BuildConfig) info() hnswgraph.BuildInfo {
	return hnswgraph.BuildInfo{
		BuildVersion:          buildVersion,
		LevelGeneratorVersion: levelGeneratorVersion,
		MaxNeighbors:          c.MaxNeighbors,
		LevelZeroMaxNeighbors: c.MaxNeighbors * 2,
		EfConstruction:        c.EfConstruction,
		Seed:                  c.Seed,
	}
}

// SearchConfig contains HNSW runtime defaults. It does not affect graph
// construction.
type SearchConfig struct {
	EfSearch   int
	VisitLimit int
}

// Validate checks whether the runtime search defaults are valid for HNSW.
func (c SearchConfig) Validate() error {
	if c.EfSearch <= 0 {
		return fmt.Errorf("%w: EfSearch=%d (min 1)", ErrInvalidConfig, c.EfSearch)
	}
	if c.VisitLimit <= 0 {
		return fmt.Errorf("%w: VisitLimit=%d (min 1)", ErrInvalidConfig, c.VisitLimit)
	}
	return nil
}

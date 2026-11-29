package semanticpersist

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
)

// Limits bounds persisted files and decoded data for one operation.
// Zero fields are replaced by DefaultLimits.
type Limits storage.Limits

// DefaultLimits returns the validation limits used for zero-valued fields.
func DefaultLimits() Limits { return Limits(storage.DefaultLimits()) }

// Validate checks the effective limits, using defaults for zero fields.
func (c Limits) Validate() error { return storage.Limits(c).Validate() }

// ExportOptions configures one export to a storage directory.
// ExpectedGeneration is required for optimistic concurrency control.
type ExportOptions struct {
	// Limits bounds files and decoded data. Zero fields use DefaultLimits.
	Limits Limits
	// ExpectedGeneration must match CURRENT. Use a zero Generation for the first
	// export and the generation returned by Load or the previous export thereafter.
	ExpectedGeneration *Generation
	// Pipeline is optional. For service restores, supply the canonical pipeline
	// used to build and query the index. It must match any existing generation.
	Pipeline *service.PipelineConfig
}

// LoadOptions configures one Load operation.
type LoadOptions struct {
	// Limits bounds files and decoded data. Zero fields use DefaultLimits.
	Limits Limits
	// Client requests a model-backed Service in addition to the raw index.
	// When nil, Load does not require a saved pipeline or bind a client.
	Client embedding.Client
}

// PruneOptions configures one Prune operation.
type PruneOptions struct {
	// RetainGenerations is the total number of valid committed generations to
	// retain, including the generation named by CURRENT. It must be positive.
	RetainGenerations int
	Limits            Limits
}

// SetCurrentGenerationOptions selects an existing generation and sets validation limits.
type SetCurrentGenerationOptions struct {
	Limits     Limits
	Generation Generation
}

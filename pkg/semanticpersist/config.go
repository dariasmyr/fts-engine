package semanticpersist

import (
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
)

// Limits bounds persisted files and decoded data for one operation.
// Zero fields are replaced by DefaultLimits.
type Limits storagefiles.Limits

// DefaultLimits returns the validation limits used for zero-valued fields.
func DefaultLimits() Limits { return Limits(storagefiles.DefaultLimits()) }

// Validate checks the effective limits, using defaults for zero fields.
func (c Limits) Validate() error { return storagefiles.Limits(c).Validate() }

// SaveOptions configures one save to a storage directory.
type SaveOptions struct {
	// Limits bounds files and decoded data. Zero fields use DefaultLimits.
	Limits Limits
	// ExpectedCurrentGeneration is required. Save proceeds only if CURRENT
	// still points to this generation. Use &Generation{} to require no CURRENT,
	// or pass the generation from Load or a previous successful save.
	// The save operation assigns the new generation ID; this field does not select it.
	ExpectedCurrentGeneration *Generation
	// Pipeline is an optional provenance assertion for low-level index saves.
	// Persistence validates the contract, not the origin of vector values. The
	// assertion must match any existing generation. Leave it nil for service
	// saves, which use the service's own pipeline and reject overrides.
	// The caller must not mutate it while an save is in progress.
	Pipeline *service.PipelineConfig
}

// LoadOptions configures one Load operation.
type LoadOptions struct {
	// Limits bounds files and decoded data. Zero fields use DefaultLimits.
	Limits Limits
	// Client requests a model-backed Service instead of the raw index.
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

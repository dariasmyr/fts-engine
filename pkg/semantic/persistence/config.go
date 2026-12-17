package persistence

import (
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// SaveOptions configures one save to a storage directory.
type SaveOptions struct {
	// Reuse optionally skips identity re-encoding for confirmed physical objects.
	Reuse *ReuseCache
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

// VectorAccess selects how Load accesses persisted vector rows.
type VectorAccess uint8

// VectorAccessHeap decodes vectors into the Go heap (default).
const VectorAccessHeap VectorAccess = 0

// LoadOptions configures one Load operation.
type LoadOptions struct {
	// Representation selects the in-memory rows used to score the stored graph.
	// Float32 is the default. Int8 quantizes SVEC during Load without rebuilding the graph.
	Representation vector.Representation
	// Reuse optionally records verified objects for subsequent saves.
	Reuse *ReuseCache
	// Limits bounds files and decoded data. Zero fields use DefaultLimits.
	Limits Limits
	// Client requests a model-backed Service instead of the raw index.
	// When nil, Load does not require a saved pipeline or bind a client.
	Client embedding.Client
	// VectorAccess applies only to this load and is not persisted.
	VectorAccess VectorAccess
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

// Limits bounds persisted files and decoded data for one operation.
// Zero fields are replaced by DefaultLimits.
type Limits struct {
	MaxFileBytes         uint64
	MaxVectorBytes       uint64
	MaxGraphBytes        uint64
	MaxGraphLinks        uint64
	MaxLoadBytes         uint64
	MaxEfSearch          int
	MaxVisitLimit        int
	MaxDimensions        int
	MaxVectors           int
	MaxDocuments         int
	MaxStringBytes       int
	MaxChunksPerDocument int
	MaxQueryChunks       int
	MaxK                 int
}

// settings carries the normalized limits and save checkpoints for one operation.
type settings struct {
	reuse       *ReuseCache
	limits      Limits
	checkpoints checkpoints
}

func newSettings(limits Limits) (settings, error) {
	limits, err := limits.normalized()
	if err != nil {
		return settings{}, err
	}
	return settings{limits: limits}, nil
}

// DefaultLimits returns the validation limits used for zero-valued fields.
func DefaultLimits() Limits {
	maxWireInt := int(^uint(0) >> 1)
	if uint64(maxWireInt) > math.MaxUint32 {
		maxWireInt = int(math.MaxUint32)
	}
	maxVectorCount := maxWireInt
	if uint64(maxVectorCount) == math.MaxUint32 {
		maxVectorCount--
	}
	return Limits{
		MaxFileBytes: 512 << 20, MaxVectorBytes: math.MaxUint64 - vector.FileOverhead, MaxGraphBytes: 512 << 20,
		MaxGraphLinks: math.MaxUint64, MaxLoadBytes: 1 << 30, MaxEfSearch: maxWireInt,
		MaxVisitLimit: maxWireInt, MaxDimensions: maxWireInt, MaxVectors: maxVectorCount,
		MaxDocuments: maxWireInt, MaxStringBytes: maxWireInt,
		MaxChunksPerDocument: maxWireInt, MaxQueryChunks: maxWireInt, MaxK: maxWireInt,
	}
}

// Validate checks the effective static persistence limits. Zero fields select
// values from DefaultLimits.
func (c Limits) Validate() error {
	_, err := c.normalized()
	return err
}

func (c Limits) normalized() (Limits, error) {
	defaults := DefaultLimits()
	c.MaxFileBytes = defaultIfZero(c.MaxFileBytes, defaults.MaxFileBytes)
	c.MaxVectorBytes = defaultIfZero(c.MaxVectorBytes, defaults.MaxVectorBytes)
	c.MaxGraphBytes = defaultIfZero(c.MaxGraphBytes, defaults.MaxGraphBytes)
	c.MaxGraphLinks = defaultIfZero(c.MaxGraphLinks, defaults.MaxGraphLinks)
	c.MaxLoadBytes = defaultIfZero(c.MaxLoadBytes, defaults.MaxLoadBytes)
	c.MaxEfSearch = defaultIfZero(c.MaxEfSearch, defaults.MaxEfSearch)
	c.MaxVisitLimit = defaultIfZero(c.MaxVisitLimit, defaults.MaxVisitLimit)
	c.MaxDimensions = defaultIfZero(c.MaxDimensions, defaults.MaxDimensions)
	c.MaxVectors = defaultIfZero(c.MaxVectors, defaults.MaxVectors)
	c.MaxDocuments = defaultIfZero(c.MaxDocuments, defaults.MaxDocuments)
	c.MaxStringBytes = defaultIfZero(c.MaxStringBytes, defaults.MaxStringBytes)
	c.MaxChunksPerDocument = defaultIfZero(c.MaxChunksPerDocument, defaults.MaxChunksPerDocument)
	c.MaxQueryChunks = defaultIfZero(c.MaxQueryChunks, defaults.MaxQueryChunks)
	c.MaxK = defaultIfZero(c.MaxK, defaults.MaxK)
	if err := validateLimits(c); err != nil {
		return Limits{}, err
	}
	return c, nil
}

func defaultIfZero[T comparable](value, fallback T) T {
	var zero T
	if value == zero {
		return fallback
	}
	return value
}

func validateLimits(limits Limits) error {
	if limits.MaxFileBytes == 0 || limits.MaxFileBytes >= math.MaxInt64 ||
		limits.MaxVectorBytes == 0 || limits.MaxVectorBytes > math.MaxUint64-vector.FileOverhead ||
		limits.MaxGraphBytes == 0 || limits.MaxGraphBytes >= math.MaxInt64 || limits.MaxGraphLinks == 0 ||
		limits.MaxLoadBytes < limits.MaxFileBytes || limits.MaxLoadBytes >= math.MaxInt64 ||
		limits.MaxEfSearch <= 0 || limits.MaxVisitLimit <= 0 || limits.MaxDimensions <= 0 ||
		limits.MaxVectors <= 0 || limits.MaxDocuments <= 0 || limits.MaxStringBytes <= 0 ||
		limits.MaxChunksPerDocument <= 0 || limits.MaxQueryChunks <= 0 || limits.MaxK <= 0 ||
		uint64(limits.MaxVectors) >= math.MaxUint32 || uint64(limits.MaxDocuments) > math.MaxUint32 ||
		uint64(limits.MaxStringBytes) > math.MaxUint32 || uint64(limits.MaxChunksPerDocument) > math.MaxUint32 ||
		uint64(limits.MaxQueryChunks) > math.MaxUint32 ||
		uint64(limits.MaxK) > math.MaxUint32 {
		return ErrLimitExceeded
	}
	return nil
}

func (limits Limits) recordLimits() record.Limits {
	return record.Limits{MaxFileBytes: limits.MaxFileBytes, MaxStringBytes: limits.MaxStringBytes}
}

func (limits Limits) manifestConfig() manifestcodec.Config {
	// Every persisted segment contains at least one vector, so MaxVectors is a
	// conservative upper bound for the number of segments without expanding the public API.
	return manifestcodec.Config{
		Limits:      limits.recordLimits(),
		MaxSegments: limits.MaxVectors,
	}
}

func (limits Limits) stateConfig() statecodec.Config {
	return statecodec.Config{
		Limits:         limits.recordLimits(),
		MaxVectorBytes: limits.MaxVectorBytes, MaxDimensions: limits.MaxDimensions,
		MaxVectors: limits.MaxVectors, MaxSegments: limits.MaxVectors,
		MaxDocuments: limits.MaxDocuments, MaxChunksPerDocument: limits.MaxChunksPerDocument,
		MaxQueryChunks: limits.MaxQueryChunks,
		MaxK:           limits.MaxK, MaxEfSearch: limits.MaxEfSearch, MaxVisitLimit: limits.MaxVisitLimit,
	}
}

func (limits Limits) vectorFileLimits() vector.FileLimits {
	return vector.FileLimits{
		MaxVectorBytes: limits.MaxVectorBytes, MaxVectors: limits.MaxVectors,
		MaxDimensions: limits.MaxDimensions,
	}
}

func (limits Limits) maxVectorFileBytes() uint64 {
	return min(limits.MaxFileBytes, limits.MaxVectorBytes+vector.FileOverhead)
}

func (limits Limits) maxGraphFileBytes() uint64 {
	return min(limits.MaxFileBytes, limits.MaxGraphBytes)
}

package index

import (
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/statecodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// PruneOptions configures one Prune operation.
type PruneOptions struct {
	// RetainGenerations is the total number of valid committed generations to
	// retain, including the generation named by CURRENT. It must be positive.
	RetainGenerations int
	Limits            Limits
}

// Limits bounds persisted files and decoded data for one operation.
// Zero fields are replaced by DefaultLimits.
type Limits struct {
	MaxFileBytes         uint64
	MaxVectorBytes       uint64
	MaxGraphBytes        uint64
	MaxGraphLinks        uint64 // Passed to the HNSW decoder as MaxLinks.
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
	for _, field := range [...]struct {
		name       string
		value, max uint64
	}{
		{"MaxFileBytes", limits.MaxFileBytes, math.MaxInt64 - 1},
		{"MaxVectorBytes", limits.MaxVectorBytes, math.MaxUint64 - vector.FileOverhead},
		{"MaxGraphBytes", limits.MaxGraphBytes, math.MaxInt64 - 1},
		{"MaxGraphLinks", limits.MaxGraphLinks, math.MaxUint64},
		{"MaxLoadBytes", limits.MaxLoadBytes, math.MaxInt64 - 1},
	} {
		if field.value == 0 || field.value > field.max {
			return fmt.Errorf("%w: %s=%d outside [1, %d]", ErrLimitExceeded, field.name, field.value, field.max)
		}
	}
	if limits.MaxLoadBytes < limits.MaxFileBytes {
		return fmt.Errorf("%w: MaxLoadBytes=%d must be at least MaxFileBytes=%d", ErrLimitExceeded, limits.MaxLoadBytes, limits.MaxFileBytes)
	}
	for _, field := range [...]struct {
		name  string
		value int
		max   uint64
	}{
		{"MaxEfSearch", limits.MaxEfSearch, math.MaxInt},
		{"MaxVisitLimit", limits.MaxVisitLimit, math.MaxInt},
		{"MaxDimensions", limits.MaxDimensions, math.MaxInt},
		{"MaxVectors", limits.MaxVectors, math.MaxUint32 - 1},
		{"MaxDocuments", limits.MaxDocuments, math.MaxUint32},
		{"MaxStringBytes", limits.MaxStringBytes, math.MaxUint32},
		{"MaxChunksPerDocument", limits.MaxChunksPerDocument, math.MaxUint32},
		{"MaxQueryChunks", limits.MaxQueryChunks, math.MaxUint32},
		{"MaxK", limits.MaxK, math.MaxUint32},
	} {
		if field.value <= 0 || uint64(field.value) > field.max {
			return fmt.Errorf("%w: %s=%d outside [1, %d]", ErrLimitExceeded, field.name, field.value, field.max)
		}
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

func (limits Limits) stateConfig() statecodec.Limits {
	return statecodec.Limits{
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

func (limits Limits) checkVectorFileSize(size uint64) error {
	if size > limits.MaxFileBytes {
		return fmt.Errorf("%w: vector file size %d bytes exceeds MaxFileBytes=%d", ErrLimitExceeded, size, limits.MaxFileBytes)
	}
	if size > limits.maxVectorFileBytes() {
		payload := size - vector.FileOverhead
		return fmt.Errorf("%w: vector payload %d bytes exceeds MaxVectorBytes=%d", ErrLimitExceeded, payload, limits.MaxVectorBytes)
	}
	return nil
}

func (limits Limits) checkGraphFileSize(size uint64) error {
	if size > limits.MaxFileBytes {
		return fmt.Errorf("%w: graph size %d bytes exceeds MaxFileBytes=%d", ErrLimitExceeded, size, limits.MaxFileBytes)
	}
	if size > limits.MaxGraphBytes {
		return fmt.Errorf("%w: graph size %d bytes exceeds MaxGraphBytes=%d", ErrLimitExceeded, size, limits.MaxGraphBytes)
	}
	return nil
}

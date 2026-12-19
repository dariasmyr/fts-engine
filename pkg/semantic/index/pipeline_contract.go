package index

import (
	"errors"
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

var ErrUnsupportedEncodingBehavior = errors.New("semantic encoding: unsupported encoding behavior version")

const (
	// CurrentEncodingBehaviorVersion identifies the built-in field ordering,
	// chunk identity, prefix, and embedding assembly semantics.
	CurrentEncodingBehaviorVersion = uint32(1)
	defaultMaxFields               = 16
	defaultMaxSourceBytes          = uint64(1 << 20)
)

// PipelineContract is the frozen, reproducible contract of the standard encoder.
type PipelineContract struct {
	Model                   embedding.Model
	Chunking                chunk.Config
	EncodingBehaviorVersion uint32
	Limits                  EncodingLimits
}

// EncodingLimits bounds source text and embedding material per encoding call.
type EncodingLimits struct {
	MaxFields         int
	MaxSourceBytes    uint64
	MaxEmbeddingBytes uint64
}

// NormalizeForNew applies defaults for a new pipeline with canonical indexConfig.
func (p PipelineContract) NormalizeForNew(indexConfig Config) (PipelineContract, error) {
	if p.EncodingBehaviorVersion == 0 {
		p.EncodingBehaviorVersion = CurrentEncodingBehaviorVersion
	}
	if p.EncodingBehaviorVersion != CurrentEncodingBehaviorVersion {
		return PipelineContract{}, ErrUnsupportedEncodingBehavior
	}
	if p.Model.Validate() != nil || p.Model.Dimensions != indexConfig.Dimensions ||
		p.Chunking.TargetBytes < 0 || p.Chunking.MaxBytes < 0 || p.Chunking.OverlapBytes < 0 ||
		uint64(p.Chunking.TargetBytes) > math.MaxUint32 || uint64(p.Chunking.MaxBytes) > math.MaxUint32 ||
		uint64(p.Chunking.OverlapBytes) > math.MaxUint32 || p.Chunking.Validate() != nil {
		return PipelineContract{}, ErrInvalidConfig
	}
	maxChunks := max(
		indexConfig.Operational.Ingestion.MaxChunksPerDocument,
		indexConfig.Operational.Search.MaxQueryChunks,
	)
	limits, err := p.Limits.normalized(indexConfig.Dimensions, maxChunks)
	if err != nil {
		return PipelineContract{}, err
	}
	p.Limits = limits
	return p, nil
}

// ValidateCanonical checks a persisted pipeline without applying defaults.
func (p PipelineContract) ValidateCanonical(indexConfig Config) error {
	n, err := p.NormalizeForNew(indexConfig)
	if err != nil || n != p {
		return ErrInvalidConfig
	}
	return nil
}

func (c EncodingLimits) normalized(dimensions, maxChunks int) (EncodingLimits, error) {
	if c.MaxFields < 0 || dimensions <= 0 || maxChunks <= 0 || uint64(dimensions) > math.MaxUint64/4 {
		return EncodingLimits{}, ErrInvalidConfig
	}
	bpv := uint64(dimensions) * 4
	if uint64(maxChunks) > math.MaxUint64/bpv {
		return EncodingLimits{}, ErrInvalidConfig
	}
	if c.MaxFields == 0 {
		c.MaxFields = defaultMaxFields
	}
	if c.MaxSourceBytes == 0 {
		c.MaxSourceBytes = defaultMaxSourceBytes
	}
	if c.MaxEmbeddingBytes == 0 {
		c.MaxEmbeddingBytes = uint64(maxChunks) * bpv
	}
	if c.MaxEmbeddingBytes < bpv {
		return EncodingLimits{}, ErrInvalidConfig
	}
	return c, nil
}

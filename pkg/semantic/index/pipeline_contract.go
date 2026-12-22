package index

import (
	"errors"
	"fmt"
	"math"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

var ErrUnsupportedEncodingBehavior = errors.New("unsupported encoding version")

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
		return PipelineContract{}, fmt.Errorf("%w: got %d, supported %d", ErrUnsupportedEncodingBehavior, p.EncodingBehaviorVersion, CurrentEncodingBehaviorVersion)
	}
	if err := p.Model.Validate(); err != nil {
		return PipelineContract{}, classifiedError{ErrInvalidConfig, err}
	}
	if p.Model.Dimensions != indexConfig.Dimensions {
		return PipelineContract{}, fmt.Errorf("%w: model dimensions %d differ from index dimensions %d",
			ErrInvalidConfig, p.Model.Dimensions, indexConfig.Dimensions)
	}
	if err := p.Chunking.Validate(); err != nil {
		return PipelineContract{}, classifiedError{ErrInvalidConfig, err}
	}
	if uint64(p.Chunking.MaxBytes) > math.MaxUint32 {
		return PipelineContract{}, fmt.Errorf("%w: chunking MaxBytes=%d exceeds uint32", ErrInvalidConfig, p.Chunking.MaxBytes)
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
	if errors.Is(err, ErrUnsupportedEncodingBehavior) {
		return classifiedError{ErrInvalidConfig, err}
	}
	if err != nil {
		return err
	}
	if n != p {
		return fmt.Errorf("%w: pipeline defaults have not been applied", ErrInvalidConfig)
	}
	return nil
}

func (c EncodingLimits) normalized(dimensions, maxChunks int) (EncodingLimits, error) {
	if c.MaxFields < 0 {
		return EncodingLimits{}, fmt.Errorf("%w: MaxFields=%d must not be negative", ErrInvalidConfig, c.MaxFields)
	}
	if dimensions <= 0 || maxChunks <= 0 || uint64(dimensions) > math.MaxUint64/4 {
		return EncodingLimits{}, fmt.Errorf("%w: invalid embedding shape (%d chunks, %d dimensions)", ErrInvalidConfig, maxChunks, dimensions)
	}
	bytesPerVector := uint64(dimensions) * 4
	if uint64(maxChunks) > math.MaxUint64/bytesPerVector {
		return EncodingLimits{}, fmt.Errorf("%w: embedding size overflows for %d chunks of %d bytes", ErrInvalidConfig, maxChunks, bytesPerVector)
	}
	if c.MaxFields == 0 {
		c.MaxFields = defaultMaxFields
	}
	if c.MaxSourceBytes == 0 {
		c.MaxSourceBytes = defaultMaxSourceBytes
	}
	if c.MaxEmbeddingBytes == 0 {
		c.MaxEmbeddingBytes = uint64(maxChunks) * bytesPerVector
	}
	if c.MaxEmbeddingBytes < bytesPerVector {
		return EncodingLimits{}, fmt.Errorf("%w: MaxEmbeddingBytes=%d cannot fit one vector of %d bytes", ErrInvalidConfig, c.MaxEmbeddingBytes, bytesPerVector)
	}
	return c, nil
}

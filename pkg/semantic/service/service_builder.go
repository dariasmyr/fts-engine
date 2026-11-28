package service

import (
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
)

// newBuiltInEncoder constructs the standard encoder from an already validated
// canonical service config. New and Restore own normalization and strict
// validation respectively.
func newBuiltInEncoder(client embedding.Client, config Config) (*encoding.Encoder, error) {
	splitter, err := chunk.NewSplitter(config.Pipeline.Chunking)
	if err != nil {
		return nil, fmt.Errorf("%w: chunking config: %w", ErrInvalidConfig, err)
	}
	return encoding.NewEncoder(encoding.EncoderConfig{
		Client:   client,
		Splitter: splitter,
		DocumentLimits: inputLimits(
			config.Pipeline.Limits,
			config.Index.Operational.Ingestion.MaxChunksPerDocument,
		),
		QueryLimits: inputLimits(
			config.Pipeline.Limits,
			config.Index.Operational.Search.MaxQueryChunks,
		),
	})
}

func inputLimits(limits EncodingLimits, maxChunks int) encoding.InputLimits {
	return encoding.InputLimits{
		MaxFields:         limits.MaxFields,
		MaxSourceBytes:    limits.MaxSourceBytes,
		MaxChunks:         maxChunks,
		MaxEmbeddingBytes: limits.MaxEmbeddingBytes,
	}
}

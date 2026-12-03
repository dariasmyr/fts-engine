package service

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Service provides document-level semantic indexing and text search. New owns
// the standard model-bound preparation pipeline; NewService accepts external
// encoders. Index remains independent from document encoding.
type Service struct {
	index           *index.Index
	documentEncoder DocumentEncoder
	queryEncoder    QueryEncoder
	pipeline        *PipelineConfig
}

// DocumentEncoder prepares source documents for indexing.
type DocumentEncoder interface {
	EncodeDocument(context.Context, fts.Document) ([]index.ChunkEmbedding, error)
}

// QueryEncoder prepares text and document queries for search.
type QueryEncoder interface {
	EncodeQuery(context.Context, string) ([][]float32, error)
	EncodeQueryDocument(context.Context, fts.Document) ([][]float32, error)
}

// New constructs a model-backed service with the built-in chunk splitter.
func New(client embedding.Client, config Config) (*Service, error) {
	if client == nil || client.Model() != config.Pipeline.Model {
		return nil, ErrInvalidConfig
	}
	config, err := config.normalized()
	if err != nil {
		return nil, err
	}
	encoder, err := newBuiltInPipeline(client, config)
	if err != nil {
		return nil, err
	}
	idx, err := index.New(config.Index)
	if err != nil {
		return nil, err
	}
	service, err := NewService(idx, encoder, encoder)
	if err != nil {
		return nil, err
	}
	service.pipeline = &config.Pipeline
	return service, nil
}

// Restore binds a persisted index to its saved model pipeline. It performs no
// persistence I/O and applies no configuration defaults.
// On success ownership of idx transfers to the service: callers must not
// mutate it afterward. The caller asserts that its existing and pending
// vectors were prepared by saved; model identity cannot be inferred from
// vector values. Use semanticpersist.Load for a normal persisted restore.
func Restore(
	idx *index.Index,
	client embedding.Client,
	saved PipelineConfig,
) (*Service, error) {
	if idx == nil || client == nil || idx.Config().ValidateCanonical() != nil ||
		saved.ValidateCanonical(idx.Config()) != nil || client.Model() != saved.Model {
		return nil, ErrModelServiceUnavailable
	}

	config := Config{Index: idx.Config(), Pipeline: saved}
	encoder, err := newBuiltInPipeline(client, config)
	if err != nil {
		return nil, err
	}
	service, err := NewService(idx, encoder, encoder)
	if err != nil {
		return nil, err
	}
	pipeline := saved
	service.pipeline = &pipeline
	return service, nil
}

// NewService binds custom document and query encoders to an existing index.
// Encoders are responsible for producing vectors with the dimensions expected
// by the index; each encoded batch is validated before it is staged or searched.
func NewService(
	idx *index.Index,
	documentEncoder DocumentEncoder,
	queryEncoder QueryEncoder,
) (*Service, error) {
	if idx == nil || documentEncoder == nil || queryEncoder == nil {
		return nil, ErrInvalidConfig
	}
	return &Service{
		index:           idx,
		documentEncoder: documentEncoder,
		queryEncoder:    queryEncoder,
	}, nil
}

// newBuiltInPipeline constructs the standard pipeline from an already validated
// canonical service config. New and Restore own normalization and strict
// validation respectively.
func newBuiltInPipeline(client embedding.Client, config Config) (*encoding.Pipeline, error) {
	splitter, err := chunk.NewSplitter(config.Pipeline.Chunking)
	if err != nil {
		return nil, fmt.Errorf("%w: chunking config: %w", ErrInvalidConfig, err)
	}
	return encoding.NewPipeline(encoding.PipelineConfig{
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

// Config returns the built-in model pipeline configuration. The second result
// is false for services assembled from external encoders with NewService.
func (s *Service) Config() (Config, bool) {
	if s == nil || s.pipeline == nil {
		return Config{}, false
	}
	return Config{Index: s.index.Config(), Pipeline: *s.pipeline}, true
}

// DocumentIDs returns each document in the committed semantic view exactly
// once. Pending mutations are intentionally excluded. The order is unspecified.
func (s *Service) DocumentIDs(ctx context.Context) ([]fts.DocID, error) {
	return s.index.DocumentIDs(ctx)
}

// Index returns the caller-owned index passed to NewService. For a model-backed
// service it returns nil: all document mutations must go through the pipeline.
func (s *Service) Index() *index.Index {
	if s.pipeline != nil {
		return nil
	}
	return s.index
}

// Snapshot returns detached metadata and immutable physical indexes.
// It rejects pending mutations and performs no I/O.
func (s *Service) Snapshot(ctx context.Context) (index.Snapshot, error) {
	return s.index.Snapshot(ctx)
}

// AddDocument encodes and stages a new document.
// Changes become searchable after Commit.
func (s *Service) AddDocument(
	ctx context.Context,
	document fts.Document,
) error {
	batch, err := s.encodeDocument(ctx, document)
	if err != nil {
		return err
	}

	return s.index.AddDocument(ctx, document.ID, batch)
}

// ReplaceDocument encodes and stages a replacement document.
// Changes become searchable after Commit.
func (s *Service) ReplaceDocument(
	ctx context.Context,
	document fts.Document,
) error {
	batch, err := s.encodeDocument(ctx, document)
	if err != nil {
		return err
	}

	return s.index.ReplaceDocument(ctx, document.ID, batch)
}

func (s *Service) encodeDocument(ctx context.Context, document fts.Document) ([]index.ChunkEmbedding, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.documentEncoder.EncodeDocument(ctx, document)
}

// DeleteDocument stages deletion of an indexed document.
func (s *Service) DeleteDocument(
	ctx context.Context,
	docID fts.DocID,
) error {
	return s.index.DeleteDocument(ctx, docID)
}

// SearchDocuments encodes the query document and searches
// the committed semantic view.
func (s *Service) SearchDocuments(
	ctx context.Context,
	query fts.Document,
	maxResultCount int,
) (index.DocumentSearchResult, error) {
	return s.SearchDocumentsWithConfig(
		ctx,
		query,
		maxResultCount,
		index.QueryConfig{},
	)
}

// SearchDocumentsWithConfig encodes the query and searches with explicit
// request-local query configuration.
func (s *Service) SearchDocumentsWithConfig(
	ctx context.Context,
	query fts.Document,
	maxResultCount int,
	config index.QueryConfig,
) (index.DocumentSearchResult, error) {
	if err := s.index.ValidateSearchRequest(ctx, maxResultCount, config); err != nil {
		return index.DocumentSearchResult{}, err
	}

	queries, err := s.queryEncoder.EncodeQueryDocument(ctx, query)
	if err != nil {
		return index.DocumentSearchResult{}, err
	}

	return s.index.Search(
		ctx,
		queries,
		maxResultCount,
		config,
	)
}

// Search embeds one text query and searches the committed semantic view.
func (s *Service) Search(
	ctx context.Context,
	query string,
	maxResultCount int,
) (index.DocumentSearchResult, error) {
	return s.SearchWithConfig(ctx, query, maxResultCount, index.QueryConfig{})
}

// SearchWithConfig searches one text query with explicit request-local query
// configuration.
func (s *Service) SearchWithConfig(
	ctx context.Context,
	query string,
	maxResultCount int,
	config index.QueryConfig,
) (index.DocumentSearchResult, error) {
	if err := s.index.ValidateSearchRequest(ctx, maxResultCount, config); err != nil {
		return index.DocumentSearchResult{}, err
	}
	queries, err := s.queryEncoder.EncodeQuery(ctx, query)
	if err != nil {
		return index.DocumentSearchResult{}, err
	}
	return s.index.Search(ctx, queries, maxResultCount, config)
}

// Commit publishes pending document mutations to the in-memory searchable view.
// It performs no persistence I/O itself. The optional callback follows the
// contract of [index.Index.Commit]. Use semanticpersist.CommitAndSaveService
// for a durable model-backed commit.
func (s *Service) Commit(ctx context.Context, beforePublish ...index.BeforePublish) error {
	return s.index.Commit(ctx, beforePublish...)
}

// Compact compacts committed segments in memory, using the same options as
// [index.Index.Compact]. Pending mutations must be committed first.
func (s *Service) Compact(ctx context.Context, options ...index.CompactOptions) error {
	return s.index.Compact(ctx, options...)
}

// RecommendCompaction estimates maintenance work on the committed index.
func (s *Service) RecommendCompaction(ctx context.Context, policy index.CompactionPolicy) (index.CompactionRecommendation, error) {
	return s.index.RecommendCompaction(ctx, policy)
}

// CompactIfNeeded runs one in-memory maintenance pass using policy.
func (s *Service) CompactIfNeeded(ctx context.Context, policy index.CompactionPolicy) (index.CompactionRecommendation, error) {
	return s.index.CompactIfNeeded(ctx, policy)
}

// Statistics returns a snapshot of index counters.
func (s *Service) Statistics() index.Statistics {
	return s.index.Statistics()
}

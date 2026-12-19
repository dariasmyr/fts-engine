package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// Service provides document-level semantic indexing and text search. New owns
// the standard model-bound preparation pipeline; NewWithEncoders accepts external
// encoders. Index remains independent from document encoding.
type Service struct {
	index           *index.Index
	documentEncoder DocumentEncoder
	queryEncoder    QueryEncoder
	store           *persistence.Store
}

// DocumentEncoder prepares source documents for indexing.
type DocumentEncoder interface {
	EncodeDocument(context.Context, document.Document) ([]index.ChunkEmbedding, error)
}

// QueryEncoder prepares text and document queries for search.
type QueryEncoder interface {
	EncodeQuery(context.Context, string) ([][]float32, error)
	EncodeQueryDocument(context.Context, document.Document) ([][]float32, error)
}

// New constructs a model-backed service with the built-in chunk splitter.
// If config.Persistence is set, New creates an empty generation and refuses
// to overwrite an existing index. Otherwise the service lives only in memory.
func New(ctx context.Context, client embedding.Client, config Config) (*Service, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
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
	if p := config.Persistence; p != nil {
		store, err := persistence.Create(ctx, p.Path, config.Index, persistence.CreateOptions{
			Limits: p.Limits, Pipeline: &config.Pipeline,
		})
		if err != nil {
			return nil, err
		}
		return modelService(store.Index(), encoder, store), nil
	}
	idx, err := index.New(config.Index)
	if err != nil {
		return nil, err
	}
	return modelService(idx, encoder, nil), nil
}

func modelService(idx *index.Index, encoder *encoding.Pipeline, store *persistence.Store) *Service {
	return &Service{index: idx, documentEncoder: encoder, queryEncoder: encoder, store: store}
}

// OpenOptions selects local resources without overriding the stored contract.
type OpenOptions struct {
	Path           string
	Limits         persistence.Limits
	Representation vector.Representation
}

// Open restores a model-backed service. The model must match before segment loading.
func Open(ctx context.Context, client embedding.Client, opts OpenOptions) (*Service, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if client == nil {
		return nil, ErrModelServiceUnavailable
	}
	model := client.Model()
	if model.Validate() != nil {
		return nil, ErrModelServiceUnavailable
	}
	store, err := persistence.Open(ctx, opts.Path, persistence.OpenOptions{
		Limits: opts.Limits, Representation: opts.Representation, ExpectedModel: &model,
	})
	if errors.Is(err, persistence.ErrImmutableConfigMismatch) {
		return nil, fmt.Errorf("%w: %w", ErrModelServiceUnavailable, err)
	}
	if err != nil {
		return nil, err
	}
	cfg := Config{Index: store.Index().Config(), Pipeline: store.Contract().Pipeline}
	encoder, err := newBuiltInPipeline(client, cfg)
	if err != nil {
		return nil, err
	}
	return modelService(store.Index(), encoder, store), nil
}

// NewWithEncoders binds custom document and query encoders to a caller-owned memory-only index.
// Encoders are responsible for producing vectors with the dimensions expected
// by the index; each encoded batch is validated before it is staged or searched.
func NewWithEncoders(
	idx *index.Index,
	documentEncoder DocumentEncoder,
	queryEncoder QueryEncoder,
) (*Service, error) {
	if idx == nil || idx.HasPersistence() || documentEncoder == nil || queryEncoder == nil {
		return nil, ErrInvalidConfig
	}
	return &Service{
		index:           idx,
		documentEncoder: documentEncoder,
		queryEncoder:    queryEncoder,
	}, nil
}

// newBuiltInPipeline constructs the standard pipeline from an already validated
// canonical service config. New and Open own normalization and strict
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

func inputLimits(limits encoding.EncodingLimits, maxChunks int) encoding.InputLimits {
	return encoding.InputLimits{
		MaxFields:         limits.MaxFields,
		MaxSourceBytes:    limits.MaxSourceBytes,
		MaxChunks:         maxChunks,
		MaxEmbeddingBytes: limits.MaxEmbeddingBytes,
	}
}

// DocumentIDs returns each document in the committed semantic view exactly
// once. Pending mutations are intentionally excluded. The order is unspecified.
func (s *Service) DocumentIDs(ctx context.Context) ([]document.ID, error) {
	return s.index.DocumentIDs(ctx)
}

// AddDocument encodes and stages a new document.
// Changes become searchable after Commit.
func (s *Service) AddDocument(
	ctx context.Context,
	doc document.Document,
) error {
	batch, err := s.encodeDocument(ctx, doc)
	if err != nil {
		return err
	}

	return s.index.AddDocument(ctx, doc.ID, batch)
}

// ReplaceDocument encodes and stages a replacement document.
// Changes become searchable after Commit.
func (s *Service) ReplaceDocument(
	ctx context.Context,
	doc document.Document,
) error {
	batch, err := s.encodeDocument(ctx, doc)
	if err != nil {
		return err
	}

	return s.index.ReplaceDocument(ctx, doc.ID, batch)
}

func (s *Service) encodeDocument(ctx context.Context, doc document.Document) ([]index.ChunkEmbedding, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.documentEncoder.EncodeDocument(ctx, doc)
}

// DeleteDocument stages deletion of an indexed document.
func (s *Service) DeleteDocument(
	ctx context.Context,
	docID document.ID,
) error {
	return s.index.DeleteDocument(ctx, docID)
}

// SearchOptions sets request-local budgets. Zero MaxResults selects up to
// ten hits within the index limit. Other zero fields use index defaults.
type SearchOptions struct {
	MaxResults      int
	EfSearch        int
	VisitLimit      int
	CandidateChunks int
}

func (s *Service) search(ctx context.Context, opts SearchOptions, encode func() ([][]float32, error)) (index.DocumentSearchResult, error) {
	k := opts.MaxResults
	if k == 0 {
		k = min(10, s.index.Config().Operational.Search.MaxResults)
	}
	q := index.QueryConfig{EfSearch: opts.EfSearch, VisitLimit: opts.VisitLimit, CandidateChunks: opts.CandidateChunks}
	if err := s.index.ValidateSearchRequest(ctx, k, q); err != nil {
		return index.DocumentSearchResult{}, err
	}
	rows, err := encode()
	if err != nil {
		return index.DocumentSearchResult{}, err
	}
	return s.index.Search(ctx, rows, k, q)
}

// SearchDocument searches the committed view using a document query.
func (s *Service) SearchDocument(ctx context.Context, query document.Document, opts SearchOptions) (index.DocumentSearchResult, error) {
	return s.search(ctx, opts, func() ([][]float32, error) { return s.queryEncoder.EncodeQueryDocument(ctx, query) })
}

// Search searches the committed view using a text query.
func (s *Service) Search(ctx context.Context, query string, opts SearchOptions) (index.DocumentSearchResult, error) {
	return s.search(ctx, opts, func() ([][]float32, error) { return s.queryEncoder.EncodeQuery(ctx, query) })
}

// Commit applies pending mutations using the index's persistence policy.
func (s *Service) Commit(ctx context.Context) error {
	return s.index.Commit(ctx)
}

// Compact compacts committed segments using the same options as
// [index.Index.Compact]. Pending mutations must be committed first.
func (s *Service) Compact(ctx context.Context, options index.CompactOptions) (index.CompactionResult, error) {
	return s.index.Compact(ctx, options)
}

// Statistics describes the committed view. Pending indicates staged changes.
// Storage is an independent diagnostic sample, nil for memory-only services.
type Statistics struct {
	index.Statistics
	Pending bool
	Storage *persistence.StoreStatus
}

// Statistics returns searchable counters and local storage status without I/O.
func (s *Service) Statistics() Statistics {
	counts, pending := s.index.CommittedStatistics()
	stats := Statistics{Statistics: counts, Pending: pending}
	if s.store != nil {
		status := s.store.Status()
		stats.Storage = &status
	}
	return stats
}

package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

type serviceTestEncoder struct {
	onQuery            func()
	value              []float32
	documentCalls      int
	queryCalls         int
	queryDocumentCalls int
}

func (e *serviceTestEncoder) EncodeDocument(_ context.Context, doc document.Document) ([]index.ChunkEmbedding, error) {
	e.documentCalls++
	return e.encoded(doc.ID), nil
}

func (e *serviceTestEncoder) EncodeQuery(_ context.Context, _ string) ([][]float32, error) {
	e.queryCalls++
	if e.onQuery != nil {
		e.onQuery()
	}
	return [][]float32{append([]float32(nil), e.value...)}, nil
}

func (e *serviceTestEncoder) EncodeQueryDocument(_ context.Context, _ document.Document) ([][]float32, error) {
	e.queryDocumentCalls++
	return [][]float32{append([]float32(nil), e.value...)}, nil
}

func (e *serviceTestEncoder) encoded(docID document.ID) []index.ChunkEmbedding {
	return []index.ChunkEmbedding{{
		Ref:       index.Ref{ID: "whole", DocID: docID, Field: document.DefaultField, EndByte: 1},
		Embedding: append([]float32(nil), e.value...),
	}}
}

func TestServiceUsesSeparateDocumentAndQueryEncoders(t *testing.T) {
	documents := &serviceTestEncoder{value: []float32{1, 0}}
	queries := &serviceTestEncoder{value: []float32{1, 0}}
	idx, err := index.New(serviceTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewWithEncoders(idx, documents, queries)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.AddDocument(t.Context(), document.Document{ID: "doc", Fields: map[string]document.FieldData{"body": {Text: "doc"}}}); err != nil {
		t.Fatal(err)
	}
	pending, err := service.Search(t.Context(), "query", SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(pending.Hits) != 0 {
		t.Fatalf("Search() before Commit hits = %+v, want none", pending.Hits)
	}
	if err := service.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := service.SearchDocument(t.Context(), document.Document{ID: "query", Fields: map[string]document.FieldData{"body": {Text: "query"}}}, SearchOptions{MaxResults: 1}); err != nil {
		t.Fatal(err)
	}
	committed, err := service.Search(t.Context(), "query", SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(committed.Hits) != 1 || committed.Hits[0].BestChunk.DocID != "doc" {
		t.Fatalf("Search() after Commit hits = %+v, want doc", committed.Hits)
	}
	if documents.documentCalls != 1 || queries.queryCalls != 2 || queries.queryDocumentCalls != 1 {
		t.Fatalf(
			"encoder calls: documents=%d queries=%d query documents=%d",
			documents.documentCalls,
			queries.queryCalls,
			queries.queryDocumentCalls,
		)
	}
}

func TestSearchSeesCommitDuringEncoding(t *testing.T) {
	idx, err := index.New(serviceTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	encoder := &serviceTestEncoder{value: []float32{1, 0}}
	svc, err := NewWithEncoders(idx, encoder, encoder)
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.AddDocument(t.Context(), "new", encoder.encoded("new")); err != nil {
		t.Fatal(err)
	}
	encoder.onQuery = func() {
		if err := idx.Commit(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	got, err := svc.Search(t.Context(), "query", SearchOptions{MaxResults: 1})
	if err != nil || len(got.Hits) != 1 || got.Hits[0].BestChunk.DocID != "new" {
		t.Fatalf("got %+v, %v", got, err)
	}
}

func TestServiceValidatesSearchBeforeEncoding(t *testing.T) {
	t.Parallel()

	encoder := &serviceTestEncoder{value: []float32{1, 0}}
	idx, err := index.New(serviceTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewWithEncoders(idx, encoder, encoder)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := service.Search(t.Context(), "query", SearchOptions{MaxResults: 3}); err == nil {
		t.Fatal("Search() with excessive result count returned nil error")
	}
	if _, err := service.Search(t.Context(), "query", SearchOptions{MaxResults: 1, EfSearch: 9}); err == nil {
		t.Fatal("Search() with excessive ef search returned nil error")
	}
	if encoder.queryCalls != 0 {
		t.Fatalf("query encoder calls = %d, want 0", encoder.queryCalls)
	}
}

func TestCustomEncoderSearchResultsAreDetached(t *testing.T) {
	encoder := &serviceTestEncoder{value: []float32{1, 0}}
	idx, err := index.New(serviceTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewWithEncoders(idx, encoder, encoder)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.AddDocument(t.Context(), document.Document{
		ID: "doc", Fields: map[string]document.FieldData{document.DefaultField: {Text: "x"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		got, err := service.Search(t.Context(), "query", SearchOptions{MaxResults: 1})
		if err != nil || len(got.Hits) != 1 || got.Hits[0].BestChunk.DocID != "doc" {
			t.Fatalf("detached result: %+v, %v", got, err)
		}
		got.Hits[0].BestChunk.DocID = "changed"
	}
}

func TestServiceDocumentIDsUsesCommittedView(t *testing.T) {
	t.Parallel()

	encoder := &serviceTestEncoder{value: []float32{1, 0}}
	idx, err := index.New(serviceTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewWithEncoders(idx, encoder, encoder)
	if err != nil {
		t.Fatal(err)
	}
	doc := document.Document{ID: "doc", Fields: map[string]document.FieldData{document.DefaultField: {Text: "x"}}}
	if err := service.AddDocument(t.Context(), doc); err != nil {
		t.Fatal(err)
	}
	ids, err := service.DocumentIDs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 0 {
		t.Fatalf("DocumentIDs() before Commit = %v, want empty", ids)
	}
	if err := service.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	ids, err = service.DocumentIDs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 1 || ids[0] != doc.ID {
		t.Fatalf("DocumentIDs() after Commit = %v, want [%s]", ids, doc.ID)
	}
}

func TestServiceCommitPreservesPendingOnSaveFailure(t *testing.T) {
	encoder := &serviceTestEncoder{value: []float32{1, 0}}
	root := t.TempDir()
	store, err := index.Create(t.Context(), root, serviceTestConfig(), index.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	idx := store.Index()
	if _, err := NewWithEncoders(idx, encoder, encoder); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("bound encoder index: %v", err)
	}
	service := &Service{index: idx, store: store, documentEncoder: encoder, queryEncoder: encoder}
	if err := service.AddDocument(t.Context(), document.Document{
		ID: "doc", Fields: map[string]document.FieldData{document.DefaultField: {Text: "x"}},
	}); err != nil {
		t.Fatal(err)
	}
	// A conflicting lock path must reject publication before CURRENT changes.
	lock := filepath.Join(root, "LOCK")
	if err := os.Remove(lock); err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err := os.Mkdir(lock, 0700); err != nil {
		t.Fatal(err)
	}
	before := store.Status()
	if err := service.Commit(t.Context()); err == nil || !service.Statistics().Pending || store.Status() != before {
		t.Fatalf("failed commit: %v, stats: %+v", err, service.Statistics())
	}
	result, err := service.Search(t.Context(), "query", SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 0 {
		t.Fatalf("failed candidate became searchable: %+v", result.Hits)
	}

	if err := os.Remove(lock); err != nil {
		t.Fatal(err)
	}
	if err := service.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	result, err = service.Search(t.Context(), "query", SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "doc" {
		t.Fatalf("Search() hits = %+v, want detached original doc", result.Hits)
	}
}

func serviceTestConfig() index.Config {
	return index.Config{
		Dimensions: 2,

		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 8},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 2},
			Search:    index.SearchLimits{MaxResults: 2, MaxCandidateChunks: 8},
		},
	}
}

func TestNewIndexesCommitsAndSearchesText(t *testing.T) {
	client, received := modelServiceTestClient(t, 512)
	service, err := New(t.Context(), client, defaultModelConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	if err := service.AddDocument(t.Context(), document.Document{
		ID: "doc", Fields: map[string]document.FieldData{document.DefaultField: {Text: "document text"}},
	}); err != nil {
		t.Fatal(err)
	}
	pending, err := service.Search(t.Context(), "query text", SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(pending.Hits) != 0 {
		t.Fatalf("Search() before Commit hits = %+v, want none", pending.Hits)
	}
	if err := service.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	result, err := service.Search(t.Context(), "query text", SearchOptions{MaxResults: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].BestChunk.DocID != "doc" {
		t.Fatalf("Search() hits = %+v", result.Hits)
	}
	if !slices.Equal(*received, []string{
		"document: document text",
		"query: query text",
		"query: query text",
	}) {
		t.Fatalf("embedded inputs = %q", *received)
	}
}

func TestNewAcceptsCompleteConfig(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	config, err := DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	config.Pipeline.Chunking = chunk.Config{TargetBytes: 32, MaxBytes: 48, OverlapBytes: 4}
	config.Index.Operational.Capacity.MaxLiveVectors = 256
	config.Index.Operational.Capacity.MaxStaleVectors = 256
	config.Index.Operational.Ingestion.MaxChunksPerDocument = 128
	config.Pipeline.Limits.MaxEmbeddingBytes = uint64(128 * client.Model().Dimensions * 4)
	config.Index.Operational.Search = index.SearchLimits{
		MaxResults: 12, MaxCandidateChunks: 128,
		MaxQueryChunks: 128, MaxEfSearch: 128, MaxVisitLimit: config.Index.Operational.SearchDefaults.VisitLimit,
	}

	config.Persistence = &PersistenceConfig{Path: t.TempDir()}
	service, err := New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}
	got := service.store.Contract()
	if got.Pipeline != config.Pipeline || service.index.Config() != config.Index {
		t.Fatalf("config = %+v/%+v, want %+v", got, service.index.Config(), config)
	}
}

func TestNewNormalizesPipelineLimits(t *testing.T) {
	t.Parallel()

	client, _ := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	config.Pipeline.Limits = index.EncodingLimits{}

	config.Persistence = &PersistenceConfig{Path: t.TempDir()}
	semanticService, err := New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}
	got := semanticService.store.Contract()
	if got.Pipeline.Limits.MaxFields != 16 ||
		got.Pipeline.Limits.MaxSourceBytes != 1<<20 ||
		got.Pipeline.Limits.MaxEmbeddingBytes == 0 {
		t.Fatalf("normalized pipeline limits = %+v", got.Pipeline.Limits)
	}
}

func TestNewRejectsUnavailableModel(t *testing.T) {
	t.Parallel()

	client, _ := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	other, _ := modelServiceTestClient(t, 256)
	tests := []struct {
		name   string
		client embedding.Client
	}{
		{name: "nil client"},
		{name: "model mismatch", client: other},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, err := New(t.Context(), tt.client, config); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("New() error = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestSearchPreservesSplitterFailure(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	cfg := defaultModelConfig(t, client)
	cfg.Pipeline.Chunking = chunk.Config{TargetBytes: 1, MaxBytes: 1}
	svc, err := New(t.Context(), client, cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.Search(t.Context(), "a🙂", SearchOptions{})
	if !errors.Is(err, encoding.ErrInvalidQuery) || !errors.Is(err, chunk.ErrRuneExceedsMaxBytes) ||
		!strings.Contains(err.Error(), "byte 1") || !strings.Contains(err.Error(), "MaxBytes=1") {
		t.Fatalf("Search lost splitter failure: %v", err)
	}
}

func TestNewSplitsQueriesWithDocumentSplitter(t *testing.T) {
	client, received := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	config.Pipeline.Chunking = chunk.Config{TargetBytes: 4, MaxBytes: 6, OverlapBytes: 1}
	service, err := New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := service.Search(t.Context(), "abcdefghij", SearchOptions{MaxResults: 1}); err != nil {
		t.Fatal(err)
	}
	want := []string{"query: abcd", "query: defg", "query: ghij"}
	if !slices.Equal(*received, want) {
		t.Fatalf("embedded inputs = %q, want %q", *received, want)
	}
}

func TestQueryConfigIsRequestLocal(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	service, err := New(t.Context(), client, defaultModelConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	before := service.index.Config()
	if _, err := service.Search(t.Context(), "query", SearchOptions{MaxResults: 1, EfSearch: 10}); err != nil {
		t.Fatal(err)
	}
	after := service.index.Config()
	if after != before {
		t.Fatal("request-local query config changed static semantic config")
	}
}

func TestNewBoundsAutomaticallySplitQueries(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	config.Pipeline.Chunking = chunk.Config{TargetBytes: 4, MaxBytes: 6, OverlapBytes: 1}
	config.Index.Operational.Ingestion.MaxChunksPerDocument = 2
	config.Index.Operational.Search.MaxQueryChunks = 2
	service, err := New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}

	_, err = service.Search(t.Context(), "abcdefghij", SearchOptions{MaxResults: 1})
	if !errors.Is(err, encoding.ErrInputLimitExceeded) {
		t.Fatalf("Search() chunk-limit error = %v, want ErrInputLimitExceeded", err)
	}

	_, err = service.Search(t.Context(), strings.Repeat("a", int(config.Pipeline.Limits.MaxSourceBytes)+1), SearchOptions{MaxResults: 1})
	if !errors.Is(err, encoding.ErrInputLimitExceeded) {
		t.Fatalf("Search() source-limit error = %v, want ErrInputLimitExceeded", err)
	}
}

func TestNewPreservesProviderAndContextErrors(t *testing.T) {
	providerError := errors.New("provider unavailable")
	client, err := embedding.NewClient(embedding.Model{
		ID: "model", Revision: "revision", Dimensions: 2, ContextTokens: 512,
	}, func(context.Context, []string) ([][]float32, error) {
		return nil, providerError
	})
	if err != nil {
		t.Fatal(err)
	}
	service, err := New(t.Context(), client, defaultModelConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	err = service.AddDocument(t.Context(), document.Document{
		ID: "doc", Fields: map[string]document.FieldData{document.DefaultField: {Text: "text"}},
	})
	if !errors.Is(err, providerError) {
		t.Fatalf("AddDocument() error = %v, want provider error", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := service.Search(ctx, "query", SearchOptions{MaxResults: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Search() error = %v, want context canceled", err)
	}
}

func TestServiceRejectsMalformedMetadataBeforeEmbedding(t *testing.T) {
	invalidUTF8 := string([]byte{0xff})
	tests := []struct {
		name string
		doc  document.Document
	}{
		{
			name: "document ID",
			doc: document.Document{ID: document.ID(invalidUTF8), Fields: map[string]document.FieldData{
				"body": {Text: "text"},
			}},
		},
		{
			name: "field",
			doc: document.Document{ID: "doc", Fields: map[string]document.FieldData{
				invalidUTF8: {Text: "text"},
			}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			client, err := embedding.NewClient(embedding.Model{
				ID: "model", Revision: "revision", Dimensions: 2, ContextTokens: 512,
			}, func(_ context.Context, texts []string) ([][]float32, error) {
				calls++
				return make([][]float32, len(texts)), nil
			})
			if err != nil {
				t.Fatal(err)
			}
			semanticService, err := New(t.Context(), client, defaultModelConfig(t, client))
			if err != nil {
				t.Fatal(err)
			}
			if err := semanticService.AddDocument(t.Context(), tt.doc); !errors.Is(err, encoding.ErrInvalidDocument) {
				t.Fatalf("AddDocument() error = %v, want ErrInvalidDocument", err)
			}
			if calls != 0 {
				t.Fatalf("embedding calls = %d, want 0", calls)
			}
		})
	}
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{name: "invalid indexed vectors", mutate: func(c *Config) { c.Index.Operational.Capacity.MaxLiveVectors = 0 }},
		{name: "invalid document chunks", mutate: func(c *Config) { c.Index.Operational.Ingestion.MaxChunksPerDocument = 0 }},
		{name: "invalid search config", mutate: func(c *Config) { c.Index.Operational.Search = index.SearchLimits{} }},
		{name: "search candidates exceed capacity", mutate: func(c *Config) {
			c.Index.Operational.Capacity.MaxLiveVectors = 10
			c.Index.Operational.Capacity.MaxStaleVectors = 10
			c.Index.Operational.Search = index.SearchLimits{MaxResults: 5, MaxCandidateChunks: 11}
		}},
		{name: "invalid built-in chunking", mutate: func(c *Config) { c.Pipeline.Chunking = chunk.Config{} }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := defaultModelConfig(t, client)
			test.mutate(&config)
			if _, err := New(t.Context(), client, config); !errors.Is(err, index.ErrInvalidConfig) {
				t.Fatalf("New() error = %v, want index.ErrInvalidConfig", err)
			}
		})
	}

}

func TestNewUsesIndependentDocumentAndQueryChunkLimits(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	config.Index.Operational.Ingestion.MaxChunksPerDocument = 7
	config.Index.Operational.Search = index.SearchLimits{
		MaxResults:         5,
		MaxCandidateChunks: 10,
		MaxQueryChunks:     3,
	}
	service, err := New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}
	documents, ok := service.documentEncoder.(*encoding.Pipeline)
	if !ok {
		t.Fatalf("document encoder type = %T", service.documentEncoder)
	}
	if service.index.Config().Operational.Ingestion.MaxChunksPerDocument != 7 {
		t.Fatalf("index document chunk limit = %d, want 7", service.index.Config().Operational.Ingestion.MaxChunksPerDocument)
	}
	queries, ok := service.queryEncoder.(*encoding.Pipeline)
	if !ok {
		t.Fatalf("query encoder type = %T", service.queryEncoder)
	}
	if documents != queries {
		t.Fatal("built-in service uses different document and query encoders")
	}
	if service.index.Config().Operational.Search.MaxQueryChunks != 3 {
		t.Fatalf("index query chunk limit = %d, want 3", service.index.Config().Operational.Search.MaxQueryChunks)
	}
}

func TestNewUsesConfiguredEncodingLimits(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	config.Pipeline.Limits = index.EncodingLimits{
		MaxFields: 2, MaxSourceBytes: 128, MaxEmbeddingBytes: 16,
	}
	service, err := New(t.Context(), client, config)
	if err != nil {
		t.Fatal(err)
	}

	documents := service.documentEncoder.(*encoding.Pipeline)
	queries := service.queryEncoder.(*encoding.Pipeline)
	if documents != queries {
		t.Fatal("built-in service uses different document and query encoders")
	}
}

func modelServiceTestClient(t *testing.T, contextTokens int) (embedding.Client, *[]string) {
	t.Helper()
	received := []string{}
	client, err := embedding.NewClient(embedding.Model{
		ID: "model", Revision: "revision", Dimensions: 2, ContextTokens: contextTokens,
		DocumentPrefix: "document: ", QueryPrefix: "query: ",
	}, func(_ context.Context, texts []string) ([][]float32, error) {
		received = append(received, texts...)
		vectors := make([][]float32, len(texts))
		for i := range vectors {
			vectors[i] = []float32{1, 0}
		}
		return vectors, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return client, &received
}

func defaultModelConfig(t *testing.T, client embedding.Client) Config {
	t.Helper()
	config, err := DefaultConfig(client.Model())
	if err != nil {
		t.Fatal(err)
	}
	return config
}

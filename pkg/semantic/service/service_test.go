package service

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

type serviceTestEncoder struct {
	value              []float32
	documentCalls      int
	queryCalls         int
	queryDocumentCalls int
}

func (e *serviceTestEncoder) EncodeDocument(_ context.Context, document fts.Document) ([]index.ChunkEmbedding, error) {
	e.documentCalls++
	return e.encoded(document.ID), nil
}

func (e *serviceTestEncoder) EncodeQuery(_ context.Context, _ string) ([][]float32, error) {
	e.queryCalls++
	return [][]float32{append([]float32(nil), e.value...)}, nil
}

func (e *serviceTestEncoder) EncodeQueryDocument(_ context.Context, _ fts.Document) ([][]float32, error) {
	e.queryDocumentCalls++
	return [][]float32{append([]float32(nil), e.value...)}, nil
}

func (e *serviceTestEncoder) encoded(docID fts.DocID) []index.ChunkEmbedding {
	return []index.ChunkEmbedding{{
		Ref:       index.Ref{ID: "whole", DocID: docID, Field: fts.DefaultField, EndByte: 1},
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
	service, err := NewService(idx, documents, queries)
	if err != nil {
		t.Fatal(err)
	}
	if config, ok := service.Config(); ok || config != (Config{}) {
		t.Fatalf("Config() = %+v, %v; want unavailable", config, ok)
	}
	if err := service.AddDocument(t.Context(), fts.Document{ID: "doc", Fields: map[string]fts.FieldData{"body": {Text: "doc"}}}); err != nil {
		t.Fatal(err)
	}
	pending, err := service.Search(t.Context(), "query", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending.Hits) != 0 {
		t.Fatalf("Search() before Commit hits = %+v, want none", pending.Hits)
	}
	if err := service.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := service.SearchDocuments(t.Context(), fts.Document{ID: "query", Fields: map[string]fts.FieldData{"body": {Text: "query"}}}, 1); err != nil {
		t.Fatal(err)
	}
	committed, err := service.Search(t.Context(), "query", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(committed.Hits) != 1 || committed.Hits[0].DocID != "doc" {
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

func TestServiceValidatesSearchBeforeEncoding(t *testing.T) {
	t.Parallel()

	encoder := &serviceTestEncoder{value: []float32{1, 0}}
	idx, err := index.New(serviceTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewService(idx, encoder, encoder)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := service.SearchWithConfig(t.Context(), "query", 3, index.QueryConfig{}); err == nil {
		t.Fatal("SearchWithConfig() with excessive result count returned nil error")
	}
	if _, err := service.SearchWithConfig(t.Context(), "query", 1, index.QueryConfig{CandidateChunks: 9}); err == nil {
		t.Fatal("SearchWithConfig() with excessive candidate budget returned nil error")
	}
	if encoder.queryCalls != 0 {
		t.Fatalf("query encoder calls = %d, want 0", encoder.queryCalls)
	}
}

func TestServiceExportsDetachedCommittedState(t *testing.T) {
	encoder := &serviceTestEncoder{value: []float32{1, 0}}
	idx, err := index.New(serviceTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewService(idx, encoder, encoder)
	if err != nil {
		t.Fatal(err)
	}
	if service.Index() != idx {
		t.Fatal("Index() did not return the index supplied to NewService")
	}
	if err := service.AddDocument(t.Context(), fts.Document{
		ID: "doc", Fields: map[string]fts.FieldData{fts.DefaultField: {Text: "x"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	exported, _, err := service.Index().CommittedData(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	exported.Segments[0].Rows[0].Chunk.DocID = "changed"
	exported.Segments[0].LivenessWords[0] = 0
	exported.Segments = nil

	again, _, err := service.Index().CommittedData(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Segments) != 1 || again.Segments[0].Rows[0].Chunk.DocID != "doc" ||
		again.Segments[0].LivenessWords[0] == 0 {
		t.Fatalf("mutating exported state changed Service state: %+v", again.Segments)
	}
}

func TestServiceDocumentIDsUsesCommittedView(t *testing.T) {
	t.Parallel()

	encoder := &serviceTestEncoder{value: []float32{1, 0}}
	idx, err := index.New(serviceTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewService(idx, encoder, encoder)
	if err != nil {
		t.Fatal(err)
	}
	document := fts.Document{ID: "doc", Fields: map[string]fts.FieldData{fts.DefaultField: {Text: "x"}}}
	if err := service.AddDocument(t.Context(), document); err != nil {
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
	if len(ids) != 1 || ids[0] != document.ID {
		t.Fatalf("DocumentIDs() after Commit = %v, want [%s]", ids, document.ID)
	}
}

func TestServiceCommitWithExportPreservesPendingOnFailure(t *testing.T) {
	encoder := &serviceTestEncoder{value: []float32{1, 0}}
	idx, err := index.New(serviceTestConfig())
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewService(idx, encoder, encoder)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.AddDocument(t.Context(), fts.Document{
		ID: "doc", Fields: map[string]fts.FieldData{fts.DefaultField: {Text: "x"}},
	}); err != nil {
		t.Fatal(err)
	}
	want := errors.New("reject candidate")
	err = service.Index().CommitWithExport(t.Context(), func(metadata index.IndexMetadata, _ []*hnsw.Index) error {
		if metadata.Config != service.Index().Config() || metadata.IndexVersion != 1 {
			t.Fatalf("candidate = config %+v, revision %d", metadata.Config, metadata.IndexVersion)
		}
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("CommitWithExport() error = %v, want callback error", err)
	}
	if _, _, err := service.Index().CommittedData(t.Context()); !errors.Is(err, index.ErrPendingMutations) {
		t.Fatalf("CommittedData() error = %v, want ErrPendingMutations", err)
	}
	result, err := service.Search(t.Context(), "query", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 0 {
		t.Fatalf("failed candidate became searchable: %+v", result.Hits)
	}

	if err := service.Index().CommitWithExport(t.Context(), func(metadata index.IndexMetadata, _ []*hnsw.Index) error {
		metadata.Segments[0].Rows[0].Chunk.DocID = "changed"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	result, err = service.Search(t.Context(), "query", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "doc" {
		t.Fatalf("Search() hits = %+v, want detached original doc", result.Hits)
	}
}

func serviceTestConfig() index.Config {
	return index.Config{
		Dimensions: 2,
		Metric:     vector.MetricCosine,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 8},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 2},
			Search:    index.SearchLimits{MaxResults: 2, MaxCandidateChunks: 8, MaxChunksPerResult: 1},
		},
	}
}

func TestNewIndexesCommitsAndSearchesText(t *testing.T) {
	client, received := modelServiceTestClient(t, 512)
	service, err := New(client, defaultModelConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	if err := service.AddDocument(t.Context(), fts.Document{
		ID: "doc", Fields: map[string]fts.FieldData{fts.DefaultField: {Text: "document text"}},
	}); err != nil {
		t.Fatal(err)
	}
	pending, err := service.Search(t.Context(), "query text", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending.Hits) != 0 {
		t.Fatalf("Search() before Commit hits = %+v, want none", pending.Hits)
	}
	if err := service.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	result, err := service.Search(t.Context(), "query text", 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hits) != 1 || result.Hits[0].DocID != "doc" {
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
	config.Index.Metric = vector.MetricL2Squared
	config.Pipeline.Chunking = chunk.Config{TargetBytes: 32, MaxBytes: 48, OverlapBytes: 4}
	config.Index.Operational.Capacity.MaxLiveVectors = 256
	config.Index.Operational.Capacity.MaxStaleVectors = 256
	config.Index.Operational.Ingestion.MaxChunksPerDocument = 128
	config.Pipeline.Limits.MaxEmbeddingBytes = uint64(128 * client.Model().Dimensions * 4)
	config.Index.Operational.Search = index.SearchLimits{
		MaxResults: 12, MaxCandidateChunks: 128, MaxChunksPerResult: 6,
		MaxQueryChunks: 128, MaxEfSearch: 128, MaxVisitLimit: config.Index.Operational.SearchDefaults.VisitLimit,
	}

	service, err := New(client, config)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := service.Config()
	if !ok || got != config || service.index.Config() != config.Index {
		t.Fatalf("config = %+v/%+v, want %+v", got, service.index.Config(), config)
	}
}

func TestNewNormalizesPipelineLimits(t *testing.T) {
	t.Parallel()

	client, _ := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	config.Pipeline.Limits = EncodingLimits{}

	semanticService, err := New(client, config)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := semanticService.Config()
	if !ok || got.Pipeline.Limits.MaxFields != defaultMaxFields ||
		got.Pipeline.Limits.MaxSourceBytes != defaultMaxSourceBytes ||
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
			if _, err := New(tt.client, config); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("New() error = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestNewSplitsQueriesWithDocumentSplitter(t *testing.T) {
	client, received := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	config.Pipeline.Chunking = chunk.Config{TargetBytes: 4, MaxBytes: 6, OverlapBytes: 1}
	service, err := New(client, config)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := service.Search(t.Context(), "abcdefghij", 1); err != nil {
		t.Fatal(err)
	}
	want := []string{"query: abcd", "query: defg", "query: ghij"}
	if !slices.Equal(*received, want) {
		t.Fatalf("embedded inputs = %q, want %q", *received, want)
	}
}

func TestQueryConfigIsRequestLocal(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	service, err := New(client, defaultModelConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	before, ok := service.Config()
	if !ok {
		t.Fatal("Config() unavailable")
	}
	_, _ = service.SearchWithConfig(t.Context(), "query", 1, index.QueryConfig{CandidateChunks: 10})
	after, ok := service.Config()
	if !ok || after != before {
		t.Fatal("request-local query config changed static semantic config")
	}
}

func TestNewBoundsAutomaticallySplitQueries(t *testing.T) {
	client, _ := modelServiceTestClient(t, 512)
	config := defaultModelConfig(t, client)
	config.Pipeline.Chunking = chunk.Config{TargetBytes: 4, MaxBytes: 6, OverlapBytes: 1}
	config.Index.Operational.Ingestion.MaxChunksPerDocument = 2
	config.Index.Operational.Search.MaxQueryChunks = 2
	config.Index.Operational.Search.MaxChunksPerResult = 2
	service, err := New(client, config)
	if err != nil {
		t.Fatal(err)
	}

	_, err = service.Search(t.Context(), "abcdefghij", 1)
	if !errors.Is(err, encoding.ErrInputLimitExceeded) {
		t.Fatalf("Search() chunk-limit error = %v, want ErrInputLimitExceeded", err)
	}

	_, err = service.Search(t.Context(), strings.Repeat("a", int(defaultMaxSourceBytes)+1), 1)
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
	service, err := New(client, defaultModelConfig(t, client))
	if err != nil {
		t.Fatal(err)
	}
	err = service.AddDocument(t.Context(), fts.Document{
		ID: "doc", Fields: map[string]fts.FieldData{fts.DefaultField: {Text: "text"}},
	})
	if !errors.Is(err, providerError) {
		t.Fatalf("AddDocument() error = %v, want provider error", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := service.Search(ctx, "query", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("Search() error = %v, want context canceled", err)
	}
}

func TestServiceRejectsMalformedMetadataBeforeEmbedding(t *testing.T) {
	invalidUTF8 := string([]byte{0xff})
	tests := []struct {
		name     string
		document fts.Document
	}{
		{
			name: "document ID",
			document: fts.Document{ID: fts.DocID(invalidUTF8), Fields: map[string]fts.FieldData{
				"body": {Text: "text"},
			}},
		},
		{
			name: "field",
			document: fts.Document{ID: "doc", Fields: map[string]fts.FieldData{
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
			semanticService, err := New(client, defaultModelConfig(t, client))
			if err != nil {
				t.Fatal(err)
			}
			if err := semanticService.AddDocument(t.Context(), tt.document); !errors.Is(err, encoding.ErrInvalidDocument) {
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
		{name: "invalid metric", mutate: func(c *Config) { c.Index.Metric = 255 }},
		{name: "invalid indexed vectors", mutate: func(c *Config) { c.Index.Operational.Capacity.MaxLiveVectors = 0 }},
		{name: "invalid document chunks", mutate: func(c *Config) { c.Index.Operational.Ingestion.MaxChunksPerDocument = 0 }},
		{name: "invalid search config", mutate: func(c *Config) { c.Index.Operational.Search = index.SearchLimits{} }},
		{name: "search candidates exceed capacity", mutate: func(c *Config) {
			c.Index.Operational.Capacity.MaxLiveVectors = 10
			c.Index.Operational.Capacity.MaxStaleVectors = 10
			c.Index.Operational.Search = index.SearchLimits{MaxResults: 5, MaxCandidateChunks: 11, MaxChunksPerResult: 1}
		}},
		{name: "invalid built-in chunking", mutate: func(c *Config) { c.Pipeline.Chunking = chunk.Config{} }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := defaultModelConfig(t, client)
			test.mutate(&config)
			if _, err := New(client, config); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("New() error = %v, want ErrInvalidConfig", err)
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
		MaxChunksPerResult: 2,
		MaxQueryChunks:     3,
	}
	service, err := New(client, config)
	if err != nil {
		t.Fatal(err)
	}
	documents, ok := service.documentEncoder.(*encoding.Encoder)
	if !ok {
		t.Fatalf("document encoder type = %T", service.documentEncoder)
	}
	if service.index.Config().Operational.Ingestion.MaxChunksPerDocument != 7 {
		t.Fatalf("index document chunk limit = %d, want 7", service.index.Config().Operational.Ingestion.MaxChunksPerDocument)
	}
	queries, ok := service.queryEncoder.(*encoding.Encoder)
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
	config.Pipeline.Limits = EncodingLimits{
		MaxFields: 2, MaxSourceBytes: 128, MaxEmbeddingBytes: 16,
	}
	service, err := New(client, config)
	if err != nil {
		t.Fatal(err)
	}

	documents := service.documentEncoder.(*encoding.Encoder)
	queries := service.queryEncoder.(*encoding.Encoder)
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

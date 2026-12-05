package encoding

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func TestBuiltinPipelineDocumentAndQueryContract(t *testing.T) {
	t.Parallel()

	var (
		mu      sync.Mutex
		batches [][]string
	)
	client := builtinPipelineTestClient(t, func(_ context.Context, texts []string) ([][]float32, error) {
		mu.Lock()
		batches = append(batches, append([]string(nil), texts...))
		mu.Unlock()
		vectors := make([][]float32, len(texts))
		for i := range vectors {
			vectors[i] = []float32{float32(i + 1), 0}
		}
		return vectors, nil
	})
	splitter, err := chunk.NewSplitter(chunk.Config{TargetBytes: 4, MaxBytes: 6, OverlapBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	limits := InputLimits{MaxFields: 2, MaxSourceBytes: 64, MaxChunks: 8, MaxEmbeddingBytes: 64}
	encoder, err := NewPipeline(PipelineConfig{
		Client: client, Splitter: splitter, DocumentLimits: limits, QueryLimits: limits,
	})
	if err != nil {
		t.Fatal(err)
	}

	documentChunks, err := encoder.EncodeDocument(t.Context(), document.Document{
		ID: "doc",
		Fields: map[string]document.FieldData{
			"title": {Text: "xyz"},
			"body":  {Value: "abcdefghij"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	queryChunks, err := encoder.EncodeQuery(t.Context(), "abcdefghij")
	if err != nil {
		t.Fatal(err)
	}
	queryDocumentVectors, err := encoder.EncodeQueryDocument(t.Context(), document.Document{
		ID: "query",
		Fields: map[string]document.FieldData{
			"title": {Text: "xyz"},
			"body":  {Value: "abcdefghij"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	wantDocumentRefs := []index.Ref{
		{ID: "body/chunk-000000", DocID: "doc", Field: "body", Ordinal: 0, StartByte: 0, EndByte: 4},
		{ID: "body/chunk-000001", DocID: "doc", Field: "body", Ordinal: 1, StartByte: 3, EndByte: 7},
		{ID: "body/chunk-000002", DocID: "doc", Field: "body", Ordinal: 2, StartByte: 6, EndByte: 10},
		{ID: "title/chunk-000000", DocID: "doc", Field: "title", Ordinal: 0, StartByte: 0, EndByte: 3},
	}
	if got := chunkRefs(documentChunks); !reflect.DeepEqual(got, wantDocumentRefs) {
		t.Fatalf("document refs = %+v, want %+v", got, wantDocumentRefs)
	}
	wantQueryVectors := [][]float32{{1, 0}, {2, 0}, {3, 0}}
	if !reflect.DeepEqual(queryChunks, wantQueryVectors) {
		t.Fatalf("query vectors = %+v, want %+v", queryChunks, wantQueryVectors)
	}
	wantQueryDocumentVectors := [][]float32{{1, 0}, {2, 0}, {3, 0}, {4, 0}}
	if !reflect.DeepEqual(queryDocumentVectors, wantQueryDocumentVectors) {
		t.Fatalf("query document vectors = %+v, want %+v", queryDocumentVectors, wantQueryDocumentVectors)
	}
	unicodeChunks, err := encoder.EncodeQuery(t.Context(), "🙂")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(unicodeChunks, [][]float32{{1, 0}}) {
		t.Fatalf("Unicode query vectors = %+v, want [[1 0]]", unicodeChunks)
	}

	mu.Lock()
	defer mu.Unlock()
	wantBatches := [][]string{
		{"document: abcd", "document: defg", "document: ghij", "document: xyz"},
		{"query: abcd", "query: defg", "query: ghij"},
		{"query: abcd", "query: defg", "query: ghij", "query: xyz"},
		{"query: 🙂"},
	}
	if !reflect.DeepEqual(batches, wantBatches) {
		t.Fatalf("embed batches = %q, want %q", batches, wantBatches)
	}
}

func TestBuiltinPipelinePreservesErrorsAndCancellation(t *testing.T) {
	t.Parallel()

	modelErr := errors.New("model failed")
	client := builtinPipelineTestClient(t, func(context.Context, []string) ([][]float32, error) {
		return nil, modelErr
	})
	splitter, err := chunk.NewSplitter(chunk.Config{TargetBytes: 8, MaxBytes: 8})
	if err != nil {
		t.Fatal(err)
	}
	limits := InputLimits{MaxFields: 1, MaxSourceBytes: 8, MaxChunks: 1, MaxEmbeddingBytes: 8}
	encoder, err := NewPipeline(PipelineConfig{
		Client: client, Splitter: splitter, DocumentLimits: limits, QueryLimits: limits,
	})
	if err != nil {
		t.Fatal(err)
	}

	doc := document.Document{ID: "doc", Fields: map[string]document.FieldData{document.DefaultField: {Text: "text"}}}
	if _, err := encoder.EncodeDocument(t.Context(), doc); !errors.Is(err, modelErr) {
		t.Fatalf("EncodeDocument() error = %v, want model error", err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := encoder.EncodeDocument(canceled, doc); !errors.Is(err, context.Canceled) {
		t.Fatalf("EncodeDocument(canceled) error = %v, want context.Canceled", err)
	}
	invalidUTF8 := document.Document{ID: "doc", Fields: map[string]document.FieldData{document.DefaultField: {Text: string([]byte{0xff})}}}
	if _, err := encoder.EncodeDocument(t.Context(), invalidUTF8); !errors.Is(err, ErrInvalidDocument) {
		t.Fatalf("EncodeDocument(invalid UTF-8) error = %v, want ErrInvalidDocument", err)
	}
	if _, err := encoder.EncodeQueryDocument(t.Context(), document.Document{
		Fields: map[string]document.FieldData{document.DefaultField: {Text: "query"}},
	}); !errors.Is(err, ErrInvalidDocument) {
		t.Fatalf("EncodeQueryDocument(empty ID) error = %v, want ErrInvalidDocument", err)
	}
}

func TestBuiltinPipelineWithoutPrefixPreservesInputs(t *testing.T) {
	t.Parallel()

	var got []string
	client, err := embedding.NewClient(embedding.Model{
		ID: "model", Revision: "v1", Dimensions: 2, ContextTokens: 512,
	}, func(_ context.Context, texts []string) ([][]float32, error) {
		got = append([]string(nil), texts...)
		return [][]float32{{1, 0}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	limits := InputLimits{MaxFields: 1, MaxSourceBytes: 16, MaxChunks: 1, MaxEmbeddingBytes: 8}
	encoder, err := NewPipeline(PipelineConfig{Client: client, DocumentLimits: limits, QueryLimits: limits})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := encoder.EncodeQuery(t.Context(), "query"); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, []string{"query"}) {
		t.Fatalf("embed inputs = %q, want [query]", got)
	}
}

func builtinPipelineTestClient(t testing.TB, embed embedding.ClientFunc) embedding.Client {
	t.Helper()
	client, err := embedding.NewClient(embedding.Model{
		ID: "model", Revision: "v1", Dimensions: 2, ContextTokens: 512,
		DocumentPrefix: "document: ", QueryPrefix: "query: ",
	}, embed)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func chunkRefs(chunks []index.ChunkEmbedding) []index.Ref {
	refs := make([]index.Ref, len(chunks))
	for i, item := range chunks {
		refs[i] = item.Ref
	}
	return refs
}

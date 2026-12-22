package encoding

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func TestPipelineEncodeDocument(t *testing.T) {
	var gotTexts []string
	firstVector := []float32{3, 4}
	encoder := newTestPipeline(t, testEmbeddingClient(t, func(_ context.Context, texts []string) ([][]float32, error) {
		gotTexts = append([]string(nil), texts...)
		return [][]float32{firstVector, {0, 5}}, nil
	}))

	encoded, err := encoder.EncodeDocument(t.Context(), document.Document{
		ID: "doc",
		Fields: map[string]document.FieldData{
			"title": {Text: "Title"},
			"body":  {Value: "Body"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(gotTexts) != 2 || gotTexts[0] != "Body" || gotTexts[1] != "Title" {
		t.Fatalf("embedding texts = %v", gotTexts)
	}
	if len(encoded) != 2 || !slices.Equal(encoded[0].Embedding, []float32{3, 4}) {
		t.Fatalf("encoded vectors = %+v", encoded)
	}
	if &encoded[0].Embedding[0] != &firstVector[0] {
		t.Fatal("EncodeDocument() copied or replaced the provider vector row")
	}
	wantRefs := []index.Ref{
		{ID: "_whole/body", DocID: "doc", Field: "body", EndByte: 4},
		{ID: "_whole/title", DocID: "doc", Field: "title", EndByte: 5},
	}
	if got := encodedRefs(encoded); !reflect.DeepEqual(got, wantRefs) {
		t.Fatalf("encoded refs = %+v, want %+v", got, wantRefs)
	}
}

func TestEncodeDocumentsPreservesChunkMapping(t *testing.T) {
	var calls [][]string
	provider, err := embedding.NewClient(embedding.Model{
		ID: "test", Revision: "v1", Dimensions: 2, DocumentPrefix: "d: ",
	}, func(_ context.Context, texts []string) ([][]float32, error) {
		calls = append(calls, slices.Clone(texts))
		rows := make([][]float32, len(texts))
		for i, text := range texts {
			rows[i] = []float32{float32(len(text)), 1}
		}
		return rows, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	p := newTestPipeline(t, provider)
	docs := []document.Document{
		{ID: "one", Fields: map[string]document.FieldData{"title": {Text: "A"}}},
		{ID: "two", Fields: map[string]document.FieldData{"title": {Text: "ABC"}, "body": {Text: "AB"}}},
	}
	got, err := p.EncodeDocuments(t.Context(), docs, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(calls, [][]string{{"d: A", "d: AB"}, {"d: ABC"}}) {
		t.Fatalf("unexpected requests: %v", calls)
	}
	for i, doc := range docs {
		want, err := p.EncodeDocument(t.Context(), doc)
		if err != nil || !reflect.DeepEqual(got[i], want) {
			t.Fatalf("document %s: %v, got %v, want %v", doc.ID, err, got[i], want)
		}
	}
}

func TestPipelineRejectsEmbeddingCountMismatch(t *testing.T) {
	encoder := newTestPipeline(t, testEmbeddingClient(t, func(context.Context, []string) ([][]float32, error) {
		return nil, nil
	}))
	doc := document.Document{ID: "doc", Fields: map[string]document.FieldData{"body": {Text: "text"}}}
	tests := []struct {
		name string
		run  func(context.Context) error
	}{
		{name: "document", run: func(ctx context.Context) error { _, err := encoder.EncodeDocument(ctx, doc); return err }},
		{name: "query", run: func(ctx context.Context) error { _, err := encoder.EncodeQuery(ctx, "text"); return err }},
		{name: "query document", run: func(ctx context.Context) error { _, err := encoder.EncodeQueryDocument(ctx, doc); return err }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.run(t.Context()); !errors.Is(err, ErrEmbeddingCountMismatch) {
				t.Fatalf("encode error = %v, want ErrEmbeddingCountMismatch", err)
			}
		})
	}
}

func TestPipelineRejectsMalformedMetadataBeforeEmbedding(t *testing.T) {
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
			encoder := newTestPipeline(t, testEmbeddingClient(t, func(_ context.Context, texts []string) ([][]float32, error) {
				calls++
				return make([][]float32, len(texts)), nil
			}))
			if _, err := encoder.EncodeDocument(t.Context(), tt.doc); !errors.Is(err, ErrInvalidDocument) {
				t.Fatalf("EncodeDocument() error = %v, want ErrInvalidDocument", err)
			}
			if calls != 0 {
				t.Fatalf("embedding calls = %d, want 0", calls)
			}
		})
	}
}

func TestNewPipelineRejectsInvalidConfig(t *testing.T) {
	t.Parallel()

	client := testEmbeddingClient(t, func(context.Context, []string) ([][]float32, error) {
		return nil, nil
	})
	validLimits := InputLimits{
		MaxFields: 1, MaxSourceBytes: 16, MaxChunks: 1, MaxEmbeddingBytes: 8,
	}
	type testCase struct {
		name   string
		config PipelineConfig
	}
	tests := []testCase{
		{name: "nil client", config: PipelineConfig{DocumentLimits: validLimits, QueryLimits: validLimits}},
		{name: "zero limits", config: PipelineConfig{Client: client}},
		{
			name: "embedding budget below one vector",
			config: PipelineConfig{
				Client: client,
				DocumentLimits: InputLimits{
					MaxFields: 1, MaxSourceBytes: 16, MaxChunks: 1, MaxEmbeddingBytes: 4,
				},
				QueryLimits: validLimits,
			},
		},
	}
	if strconv.IntSize == 64 {
		tests = append(tests, testCase{
			name: "maximum chunks overflow embedding bytes",
			config: PipelineConfig{
				Client: client,
				DocumentLimits: InputLimits{
					MaxFields: 1, MaxSourceBytes: 16, MaxChunks: int(^uint(0) >> 1), MaxEmbeddingBytes: 8,
				},
				QueryLimits: validLimits,
			},
		})
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			if _, err := NewPipeline(test.config); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("NewPipeline() error = %v, want ErrInvalidConfig", err)
			}
			if err := test.config.Validate(); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("PipelineConfig.Validate() error = %v, want ErrInvalidConfig", err)
			}
		})
	}
}

func TestNewPipelineKeepsIndependentLimits(t *testing.T) {
	t.Parallel()

	client := testEmbeddingClient(t, func(context.Context, []string) ([][]float32, error) { return nil, nil })
	documentLimits := InputLimits{MaxFields: 2, MaxSourceBytes: 64, MaxChunks: 7, MaxEmbeddingBytes: 64}
	queryLimits := InputLimits{MaxFields: 1, MaxSourceBytes: 32, MaxChunks: 3, MaxEmbeddingBytes: 32}
	encoder, err := NewPipeline(PipelineConfig{
		Client: client, DocumentLimits: documentLimits, QueryLimits: queryLimits,
	})
	if err != nil {
		t.Fatal(err)
	}
	if encoder.documentLimits != documentLimits || encoder.queryLimits != queryLimits {
		t.Fatalf("limits = %+v/%+v, want %+v/%+v", encoder.documentLimits, encoder.queryLimits, documentLimits, queryLimits)
	}
}

func TestPipelineNumberedDocumentContract(t *testing.T) {
	t.Parallel()

	var received []string
	client := testEmbeddingClient(t, func(_ context.Context, texts []string) ([][]float32, error) {
		received = append(received, texts...)
		vectors := make([][]float32, len(texts))
		for i := range vectors {
			vectors[i] = []float32{1, 0}
		}
		return vectors, nil
	})
	splitter, err := chunk.NewSplitter(chunk.Config{TargetBytes: 4, MaxBytes: 6, OverlapBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	encoder, err := NewPipeline(PipelineConfig{
		Splitter: splitter, Client: client,
		DocumentLimits: InputLimits{MaxFields: 2, MaxSourceBytes: 64, MaxChunks: 8, MaxEmbeddingBytes: 64},
		QueryLimits:    InputLimits{MaxFields: 1, MaxSourceBytes: 64, MaxChunks: 8, MaxEmbeddingBytes: 64},
	})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := encoder.EncodeDocument(t.Context(), document.Document{
		ID: "doc",
		Fields: map[string]document.FieldData{
			"title": {Text: "xyz"},
			"body":  {Value: "abcdefghij"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	wantRefs := []index.Ref{
		{ID: "body/chunk-000000", DocID: "doc", Field: "body", StartByte: 0, EndByte: 4},
		{ID: "body/chunk-000001", DocID: "doc", Field: "body", Ordinal: 1, StartByte: 3, EndByte: 7},
		{ID: "body/chunk-000002", DocID: "doc", Field: "body", Ordinal: 2, StartByte: 6, EndByte: 10},
		{ID: "title/chunk-000000", DocID: "doc", Field: "title", StartByte: 0, EndByte: 3},
	}
	if got := encodedRefs(encoded); !reflect.DeepEqual(got, wantRefs) {
		t.Fatalf("document refs = %+v, want %+v", got, wantRefs)
	}
	wantTexts := []string{"abcd", "defg", "ghij", "xyz"}
	if !slices.Equal(received, wantTexts) {
		t.Fatalf("embedding texts = %q, want %q", received, wantTexts)
	}
}

func TestPipelineUsesModelPrefixes(t *testing.T) {
	model := embedding.Model{
		ID: "model", Revision: "digest", Dimensions: 2, ContextTokens: 512,
		DocumentPrefix: "document: ", QueryPrefix: "query: ",
	}
	var received []string
	client, err := embedding.NewClient(model, func(_ context.Context, texts []string) ([][]float32, error) {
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
	limits := InputLimits{MaxFields: 1, MaxSourceBytes: 1024, MaxChunks: 1, MaxEmbeddingBytes: 8}
	encoder, err := NewPipeline(PipelineConfig{
		DocumentLimits: limits, QueryLimits: limits, Client: client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := encoder.EncodeDocument(t.Context(), document.Document{
		ID: "input", Fields: map[string]document.FieldData{document.DefaultField: {Text: "text"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := encoder.EncodeQuery(t.Context(), "text"); err != nil {
		t.Fatal(err)
	}
	if _, err := encoder.EncodeQueryDocument(t.Context(), document.Document{
		ID: "query", Fields: map[string]document.FieldData{document.DefaultField: {Text: "text"}},
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(received, []string{"document: text", "query: text", "query: text"}) {
		t.Fatalf("embedded inputs = %q", received)
	}
}

func TestPipelineUsesSplitterForQueries(t *testing.T) {
	var received []string
	client := testEmbeddingClient(t, func(_ context.Context, texts []string) ([][]float32, error) {
		received = append(received, texts...)
		vectors := make([][]float32, len(texts))
		for i := range vectors {
			vectors[i] = []float32{1, 0}
		}
		return vectors, nil
	})
	splitter, err := chunk.NewSplitter(chunk.Config{TargetBytes: 4, MaxBytes: 6, OverlapBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	encoder, err := NewPipeline(PipelineConfig{
		Splitter: splitter, Client: client,
		DocumentLimits: InputLimits{MaxFields: 1, MaxSourceBytes: 1024, MaxChunks: 4, MaxEmbeddingBytes: 32},
		QueryLimits:    InputLimits{MaxFields: 1, MaxSourceBytes: 1024, MaxChunks: 4, MaxEmbeddingBytes: 32},
	})
	if err != nil {
		t.Fatal(err)
	}

	encoded, err := encoder.EncodeQuery(t.Context(), "abcdefghij")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"abcd", "defg", "ghij"}
	if !slices.Equal(received, want) {
		t.Fatalf("embedded inputs = %q, want %q", received, want)
	}
	wantVectors := [][]float32{{1, 0}, {1, 0}, {1, 0}}
	if !reflect.DeepEqual(encoded, wantVectors) {
		t.Fatalf("query vectors = %+v, want %+v", encoded, wantVectors)
	}
}

func TestEncodeQueryDocumentPreservesFieldAndChunkOrder(t *testing.T) {
	t.Parallel()

	model := embedding.Model{
		ID: "model", Revision: "v1", Dimensions: 2, ContextTokens: 512,
		DocumentPrefix: "document: ", QueryPrefix: "query: ",
	}
	var received []string
	var calls int
	client, err := embedding.NewClient(model, func(_ context.Context, texts []string) ([][]float32, error) {
		calls++
		received = slices.Clone(texts)
		rows := make([][]float32, len(texts))
		for i := range rows {
			rows[i] = []float32{float32(i + 1), 0}
		}
		return rows, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	splitter, err := chunk.NewSplitter(chunk.Config{TargetBytes: 4, MaxBytes: 6, OverlapBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	limits := InputLimits{MaxFields: 2, MaxSourceBytes: 32, MaxChunks: 4, MaxEmbeddingBytes: 32}
	encoder, err := NewPipeline(PipelineConfig{
		Splitter: splitter, Client: client, DocumentLimits: limits, QueryLimits: limits,
	})
	if err != nil {
		t.Fatal(err)
	}
	doc := document.Document{ID: "query", Fields: map[string]document.FieldData{
		"title": {Value: "Title"},
		"body":  {Text: "abcdefghij"},
	}}
	got, err := encoder.EncodeQueryDocument(t.Context(), doc)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"query: abcd", "query: defg", "query: ghij", "query: Title"}; !slices.Equal(received, want) {
		t.Fatalf("embedded texts = %q, want %q", received, want)
	}
	if want := [][]float32{{1, 0}, {2, 0}, {3, 0}, {4, 0}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("query vectors = %v, want %v", got, want)
	}

	for _, tc := range []struct {
		name string
		text string
		want error
	}{
		{name: "too many chunks", text: "abcdefghijklmnopqrstuvwxyz", want: ErrInputLimitExceeded},
		{name: "invalid utf-8", text: "\xff", want: ErrInvalidDocument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			callsBefore := calls
			doc.Fields["body"] = document.FieldData{Text: tc.text}
			if _, err := encoder.EncodeQueryDocument(t.Context(), doc); !errors.Is(err, tc.want) {
				t.Fatalf("EncodeQueryDocument() error = %v, want %v", err, tc.want)
			}
			if calls != callsBefore {
				t.Fatalf("invalid query called the embedding client %d times", calls-callsBefore)
			}
		})
	}
}

func TestPipelineUsesSemanticErrorsAndCancellation(t *testing.T) {
	t.Parallel()

	encoder := newTestPipeline(t, testEmbeddingClient(t, func(_ context.Context, texts []string) ([][]float32, error) {
		vectors := make([][]float32, len(texts))
		for i := range vectors {
			vectors[i] = []float32{1, 0}
		}
		return vectors, nil
	}))
	invalidUTF8 := document.Document{ID: "doc", Fields: map[string]document.FieldData{
		document.DefaultField: {Text: string([]byte{0xff})},
	}}
	if _, err := encoder.EncodeDocument(t.Context(), invalidUTF8); !errors.Is(err, ErrInvalidDocument) {
		t.Fatalf("EncodeDocument(invalid UTF-8) error = %v, want ErrInvalidDocument", err)
	}

	if _, err := encoder.EncodeQuery(t.Context(), "\xff"); !errors.Is(err, ErrInvalidQuery) || !strings.Contains(err.Error(), "UTF-8") {
		t.Fatalf("EncodeQuery(invalid UTF-8) error = %v", err)
	}
	text := strings.Repeat("x", 1025)
	if _, err := encoder.EncodeQuery(t.Context(), text); !errors.Is(err, ErrInputLimitExceeded) ||
		!strings.Contains(err.Error(), "MaxSourceBytes=1024") || !strings.Contains(err.Error(), "1025") || strings.Contains(err.Error(), text) {
		t.Fatalf("EncodeQuery(oversized) error = %v", err)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := encoder.EncodeDocument(canceled, document.Document{
		ID: "doc", Fields: map[string]document.FieldData{document.DefaultField: {Text: "text"}},
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("EncodeDocument(canceled) error = %v, want context.Canceled", err)
	}
}

func TestPipelineRejectsInvalidSplitterRange(t *testing.T) {
	t.Parallel()

	client := testEmbeddingClient(t, func(context.Context, []string) ([][]float32, error) {
		t.Fatal("embedding client called for an invalid range")
		return nil, nil
	})
	encoder, err := NewPipeline(PipelineConfig{
		DocumentLimits: InputLimits{MaxFields: 1, MaxSourceBytes: 16, MaxChunks: 1, MaxEmbeddingBytes: 8},
		QueryLimits:    InputLimits{MaxFields: 1, MaxSourceBytes: 16, MaxChunks: 1, MaxEmbeddingBytes: 8},
		Splitter:       invalidRangeSplitter{},
		Client:         client,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = encoder.EncodeDocument(t.Context(), document.Document{
		ID: "doc", Fields: map[string]document.FieldData{document.DefaultField: {Text: "text"}},
	})
	if !errors.Is(err, ErrInvalidDocument) {
		t.Fatalf("EncodeDocument() error = %v, want ErrInvalidDocument", err)
	}
}

func TestPipelineConcurrentUse(t *testing.T) {
	t.Parallel()

	client := testEmbeddingClient(t, func(_ context.Context, texts []string) ([][]float32, error) {
		vectors := make([][]float32, len(texts))
		for i := range vectors {
			vectors[i] = []float32{1, 0}
		}
		return vectors, nil
	})
	encoder := newTestPipeline(t, client)

	const workers = 32
	var wait sync.WaitGroup
	errorsByWorker := make([]error, workers)
	for worker := range workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, errorsByWorker[worker] = encoder.EncodeQuery(t.Context(), "🙂")
		}()
	}
	wait.Wait()
	for worker, err := range errorsByWorker {
		if err != nil {
			t.Fatalf("worker %d: %v", worker, err)
		}
	}
}

func testEmbeddingClient(t testing.TB, embed embedding.ClientFunc) embedding.Client {
	t.Helper()
	client, err := embedding.NewClient(embedding.Model{
		ID: "model", Revision: "v1", Dimensions: 2, ContextTokens: 512,
	}, embed)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func newTestPipeline(t *testing.T, provider embedding.Client) *Pipeline {
	t.Helper()
	encoder, err := NewPipeline(PipelineConfig{
		DocumentLimits: InputLimits{MaxFields: 4, MaxSourceBytes: 1024, MaxChunks: 4, MaxEmbeddingBytes: 1024},
		QueryLimits:    InputLimits{MaxFields: 4, MaxSourceBytes: 1024, MaxChunks: 4, MaxEmbeddingBytes: 1024},
		Client:         provider,
	})
	if err != nil {
		t.Fatal(err)
	}
	return encoder
}

func encodedRefs(chunks []index.ChunkEmbedding) []index.Ref {
	refs := make([]index.Ref, len(chunks))
	for i, item := range chunks {
		refs[i] = item.Ref
	}
	return refs
}

type invalidRangeSplitter struct{}

func (invalidRangeSplitter) Split(string) ([]chunk.Range, error) {
	return []chunk.Range{{StartByte: 1, EndByte: 5}}, nil
}

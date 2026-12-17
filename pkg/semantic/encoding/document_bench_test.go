package encoding

import (
	"context"
	"strings"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
)

func BenchmarkEncodeDocumentInputs(b *testing.B) {
	for _, workload := range []string{"whole", "split"} {
		b.Run(workload, func(b *testing.B) {
			var splitter ChunkSplitter
			if workload == "split" {
				var err error
				splitter, err = chunk.NewSplitter(chunk.Config{TargetBytes: 64, MaxBytes: 80, OverlapBytes: 8})
				if err != nil {
					b.Fatal(err)
				}
			}
			rows := make([][]float32, 64)
			for i := range rows {
				rows[i] = []float32{1, 0}
			}
			client := testEmbeddingClient(b, func(_ context.Context, texts []string) ([][]float32, error) {
				return rows[:len(texts)], nil
			})
			limits := InputLimits{MaxFields: 2, MaxSourceBytes: 4096, MaxChunks: len(rows), MaxEmbeddingBytes: 512}
			encoder, err := NewPipeline(PipelineConfig{
				Client: client, Splitter: splitter, DocumentLimits: limits, QueryLimits: limits,
			})
			if err != nil {
				b.Fatal(err)
			}
			doc := document.Document{ID: "bench", Fields: map[string]document.FieldData{
				"title": {Text: "A title"},
				"body":  {Text: strings.Repeat("A line of text. ", 40)},
			}}
			b.Run("document", func(b *testing.B) {
				ctx := b.Context()
				for b.Loop() {
					if _, err := encoder.EncodeDocument(ctx, doc); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("query", func(b *testing.B) {
				ctx := b.Context()
				for b.Loop() {
					if _, err := encoder.EncodeQueryDocument(ctx, doc); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

package service

import (
	"context"
	"fmt"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func BenchmarkServiceCommit(b *testing.B) {
	const documents = 256
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		encoder := &benchmarkEncoder{}
		idx, err := index.New(index.Config{
			Dimensions: 2,
			Metric:     vector.MetricL2Squared,
			Operational: index.OperationalLimits{
				Capacity:  index.CapacityLimits{MaxLiveVectors: documents},
				Ingestion: index.IngestionLimits{MaxChunksPerDocument: 1},
				Search:    index.SearchLimits{MaxResults: 10, MaxCandidateChunks: 64, MaxChunksPerResult: 1},
			},
		})
		if err != nil {
			b.Fatal(err)
		}
		service, err := NewService(idx, encoder, encoder)
		if err != nil {
			b.Fatal(err)
		}
		for n := range documents {
			docID := document.ID(fmt.Sprintf("doc-%06d", n))
			if err := service.AddDocument(context.Background(), document.Document{
				ID: docID, Fields: map[string]document.FieldData{document.DefaultField: {Text: "document"}},
			}); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		if err := service.Commit(context.Background(), nil); err != nil {
			b.Fatal(err)
		}
	}
}

type benchmarkEncoder struct{ next int }

func (e *benchmarkEncoder) EncodeDocument(_ context.Context, doc document.Document) ([]index.ChunkEmbedding, error) {
	chunk := benchmarkChunk(doc.ID, e.next)
	e.next++
	return []index.ChunkEmbedding{chunk}, nil
}

func (e *benchmarkEncoder) EncodeQuery(context.Context, string) ([][]float32, error) {
	return [][]float32{{0, 1}}, nil
}

func (e *benchmarkEncoder) EncodeQueryDocument(context.Context, document.Document) ([][]float32, error) {
	return [][]float32{{0, 1}}, nil
}

func benchmarkChunk(docID document.ID, n int) index.ChunkEmbedding {
	return index.ChunkEmbedding{
		Ref:       index.Ref{ID: index.ChunkID(fmt.Sprintf("chunk-%06d", n)), DocID: docID, Field: document.DefaultField, EndByte: 1},
		Embedding: []float32{float32(n), 1},
	}
}

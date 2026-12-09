package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/encoding"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// This example shows the low-level pipeline: the caller owns document and
// query encoders and binds them to an index through service.NewService.
func main() {
	ctx := context.Background()
	client := exampleEmbedder{}
	splitter := paragraphSplitter{}
	limits := encoding.InputLimits{
		MaxFields:         4,
		MaxSourceBytes:    1 << 20,
		MaxChunks:         16,
		MaxEmbeddingBytes: 1 << 20,
	}

	pipeline, err := encoding.NewPipeline(encoding.PipelineConfig{
		DocumentLimits: limits, QueryLimits: limits, Splitter: splitter, Client: client,
	})
	must(err)

	idx, err := index.New(index.Config{
		Dimensions: client.Model().Dimensions,
		Metric:     vector.MetricL2Squared,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 100, MaxStaleVectors: 100},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 16},
			Search:    index.SearchLimits{MaxResults: 10, MaxCandidateChunks: 100, MaxChunksPerResult: 3},
		},
	})
	must(err)
	semanticService, err := service.NewService(idx, pipeline, pipeline)
	must(err)

	must(semanticService.AddDocument(ctx, document.Document{
		ID: "travel",
		Fields: map[string]document.FieldData{
			"body": {Text: "A hotel stands beside the river.\n\nBoats leave every morning."},
		},
	}))
	must(semanticService.Commit(ctx, nil))

	result, err := semanticService.Search(ctx, "hotel beside the river", 1, index.QueryConfig{})
	must(err)
	for _, hit := range result.Hits {
		fmt.Printf("doc=%s distance=%.1f\n", hit.DocID, hit.Distance)
	}
}

// paragraphSplitter is application code. The same instance is supplied to the
// document and query encoders, so both paths follow the same chunking rules.
type paragraphSplitter struct{}

func (paragraphSplitter) Split(text string) ([]chunk.Range, error) {
	ranges := []chunk.Range{}
	for start := 0; start < len(text); {
		relative := strings.Index(text[start:], "\n\n")
		if relative < 0 {
			ranges = append(ranges, chunk.Range{StartByte: start, EndByte: len(text)})
			break
		}
		end := start + relative
		if end > start {
			ranges = append(ranges, chunk.Range{StartByte: start, EndByte: end})
		}
		start = end + len("\n\n")
	}
	return ranges, nil
}

type exampleEmbedder struct{}

func (exampleEmbedder) Model() embedding.Model {
	return embedding.Model{
		ID: "custom-encoder-example", Revision: "v1", Dimensions: 2, ContextTokens: 512,
	}
}

func (exampleEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	vectors := make([][]float32, len(texts))
	for i, text := range texts {
		if strings.Contains(text, "hotel") || strings.Contains(text, "river") {
			vectors[i] = []float32{0, 0}
			continue
		}
		vectors[i] = []float32{10, 0}
	}
	return vectors, nil
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

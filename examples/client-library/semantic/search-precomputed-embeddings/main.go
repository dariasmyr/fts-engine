package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// This example uses index.Index directly. The caller owns chunking and
// embedding and passes ready-to-index vectors to the low-level API.
func main() {
	ctx := context.Background()
	idx, err := index.New(index.Config{
		Dimensions: 2,
		Metric:     vector.MetricCosine,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 100, MaxStaleVectors: 100},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 10},
			Search:    index.SearchLimits{MaxResults: 10, MaxCandidateChunks: 100, MaxChunksPerResult: 3},
		},
	})
	must(err)

	must(idx.AddDocument(ctx, "hotel", []index.ChunkEmbedding{
		chunkEmbedding("hotel", "body/chunk-000000", 0, 24, []float32{1, 0}),
	}))
	must(idx.AddDocument(ctx, "boats", []index.ChunkEmbedding{
		chunkEmbedding("boats", "body/chunk-000000", 0, 20, []float32{0, 1}),
	}))
	must(idx.Commit(ctx, nil))

	result, err := idx.Search(
		ctx,
		[][]float32{{1, 0}},
		2,
		index.QueryConfig{},
	)
	must(err)
	for _, hit := range result.Hits {
		fmt.Printf("doc=%s distance=%.1f\n", hit.DocID, hit.Distance)
	}
}

func chunkEmbedding(
	docID document.ID,
	chunkID index.ChunkID,
	startByte uint64,
	endByte uint64,
	embedding []float32,
) index.ChunkEmbedding {
	return index.ChunkEmbedding{
		Ref: index.Ref{
			ID: chunkID, DocID: docID, Field: "body",
			StartByte: startByte, EndByte: endByte,
		},
		Embedding: embedding,
	}
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

package main

import (
	"context"
	"fmt"
	"os"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// This example persists a raw index.Index. The caller owns chunking and
// embedding, so only index.Config and the canonical vector matrix are saved.
func main() {
	ctx := context.Background()
	root, err := os.MkdirTemp("", "fts-semantic-index-persistence-")
	must(err)
	defer os.RemoveAll(root)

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
		chunkEmbedding("hotel", []float32{1, 0}),
	}))
	must(idx.Commit(ctx, nil))
	must(idx.AddDocument(ctx, "boats", []index.ChunkEmbedding{
		chunkEmbedding("boats", []float32{0, 1}),
	}))

	generation, err := semanticpersist.CommitAndSave(
		ctx,
		root,
		idx,
		semanticpersist.SaveOptions{
			ExpectedCurrentGeneration: &semanticpersist.Generation{},
		},
	)
	must(err)
	fmt.Printf("saved generation=%d\n", generation.ID)
	selection, err := idx.SelectCompaction(ctx, index.CompactionPolicy{MergeSegmentThreshold: 2})
	must(err)
	// Manual selection uses exactly these IDs. Nil instead explicitly requests all segments.
	opts := semanticpersist.CompactAndSaveOptions{SegmentIDs: selection.SegmentIDs, SaveOptions: semanticpersist.SaveOptions{ExpectedCurrentGeneration: &generation}}
	generation, err = semanticpersist.CompactAndSave(ctx, root, idx, opts)
	must(err)
	opts.SegmentIDs = nil
	generation, err = semanticpersist.CompactAndSave(ctx, root, idx, opts)
	must(err)

	loaded, err := semanticpersist.Load(ctx, root, semanticpersist.LoadOptions{})
	must(err)
	fmt.Printf("loaded generation=%d\n", loaded.Generation.ID)

	result, err := loaded.Index.Search(
		ctx,
		[][]float32{{1, 0}},
		2,
		index.QueryConfig{
			EfSearch:        16,
			VisitLimit:      100,
			CandidateChunks: 10,
		},
	)
	must(err)
	for _, hit := range result.Hits {
		fmt.Printf("doc=%s distance=%.1f\n", hit.DocID, hit.Distance)
	}
}

func chunkEmbedding(docID document.ID, embedding []float32) index.ChunkEmbedding {
	return index.ChunkEmbedding{
		Ref: index.Ref{
			ID: "whole", DocID: docID, Field: "body", EndByte: 1,
		},
		Embedding: embedding,
	}
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

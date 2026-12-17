// Build and search an Int8 semantic segment without a model server.
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	idx, err := index.New(index.Config{
		Representation: vector.Int8, Dimensions: 2,
		Operational: index.OperationalLimits{
			Capacity:  index.CapacityLimits{MaxLiveVectors: 8},
			Ingestion: index.IngestionLimits{MaxChunksPerDocument: 1},
			Search:    index.SearchLimits{MaxResults: 2, MaxCandidateChunks: 8, MaxChunksPerResult: 1},
		},
	})
	if err != nil {
		return err
	}
	for i, embedding := range [][]float32{{1, 0.1}, {0, 1}} {
		id := document.ID(fmt.Sprintf("doc-%d", i))
		err := idx.AddDocument(ctx, id, []index.ChunkEmbedding{{
			Ref:       index.Ref{ID: "chunk", DocID: id, Field: "body", EndByte: 1},
			Embedding: embedding,
		}})
		if err != nil {
			return err
		}
	}
	if err := idx.Commit(ctx, nil); err != nil {
		return err
	}
	result, err := idx.Search(ctx, [][]float32{{1, 0}}, 1, index.QueryConfig{})
	if err != nil {
		return err
	}
	for _, hit := range result.Hits {
		fmt.Println(hit.DocID)
	}
	return nil
}

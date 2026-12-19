package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/chunk"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

func main() {
	ctx := context.Background()
	root, err := os.MkdirTemp("", "fts-semantic-persistence-")
	must(err)
	defer os.RemoveAll(root)

	embedder := persistenceEmbedder{}
	config, err := service.DefaultConfig(embedder.Model())
	must(err)
	config.Pipeline.Chunking = chunk.Config{
		TargetBytes: 512, MaxBytes: 768, OverlapBytes: 64,
	}
	config.Index.Operational.Capacity.MaxLiveVectors = 100
	config.Index.Operational.Capacity.MaxStaleVectors = 100
	config.Index.Operational.Ingestion.MaxChunksPerDocument = 10
	config.Index.Operational.Search.MaxResults = 10
	config.Index.Operational.Search.MaxCandidateChunks = 100
	config.Index.Operational.Search.MaxChunksPerResult = 3

	config.Persistence = &service.PersistenceConfig{Path: root}
	semanticService, err := service.New(ctx, embedder, config)
	must(err)

	must(semanticService.AddDocument(ctx, newDocument("doc-a", "a-v1")))
	must(semanticService.AddDocument(ctx, newDocument("doc-b", "b")))
	must(semanticService.Commit(ctx))
	generation := semanticService.Statistics().Storage.Generation
	fmt.Printf("initial content generation=%d\n", generation.ID)
	search(ctx, semanticService, "query-v1", "after commit")

	must(semanticService.ReplaceDocument(ctx, newDocument("doc-a", "a-v2")))
	must(semanticService.Commit(ctx))
	generation = semanticService.Statistics().Storage.Generation
	fmt.Printf("updated generation=%d\n", generation.ID)

	info, err := semanticpersist.Inspect(ctx, root, semanticpersist.Limits{})
	must(err)
	fmt.Printf(
		"stored generation=%d dimensions=%d model=%s\n",
		info.Generation.ID,
		info.IndexConfig.Dimensions,
		info.Pipeline.Model.ID,
	)

	if _, err := service.New(ctx, embedder, config); !errors.Is(err, semanticpersist.ErrGenerationExists) {
		panic("existing root not protected")
	}
	opts := service.OpenOptions{Path: root}
	semanticService = nil
	loaded, err := service.Open(ctx, embedder, opts)
	must(err)
	generation = loaded.Statistics().Storage.Generation
	fmt.Printf("reopened generation=%d\n", generation.ID)
	search(ctx, loaded, "query-v2", "after reopen")

	must(loaded.AddDocument(ctx, newDocument("doc-c", "c")))
	must(loaded.Commit(ctx))
	generation = loaded.Statistics().Storage.Generation
	fmt.Printf("post-reopen generation=%d\n", generation.ID)
	previous := generation
	policy := index.CompactionPolicy{MergeSegmentThreshold: 3}
	compact := index.CompactOptions{Policy: &policy}
	result, err := loaded.Compact(ctx, compact)
	must(err)
	generation = loaded.Statistics().Storage.Generation
	if !result.Changed || loaded.Statistics().Segments != 2 {
		panic("expected partial compaction")
	}
	fmt.Printf("selected: %v\n", result.Selection.SegmentIDs)
	skip, err := loaded.Compact(ctx, compact)
	must(err)
	if skip.Changed {
		panic("expected policy skip")
	}
	_, err = semanticpersist.Prune(ctx, root, semanticpersist.PruneOptions{RetainGenerations: 2})
	must(err)
	// An operator can roll back to the retained generation with writers stopped.
	loaded = nil
	must(semanticpersist.RestoreGeneration(ctx, root, semanticpersist.RestoreGenerationOptions{Generation: previous}))
	loaded, err = service.Open(ctx, embedder, opts)
	must(err)
	if loaded.Statistics().Storage.Generation != previous {
		panic("rollback did not restore the selected generation")
	}
	fmt.Printf("durable partial=%d, rolled back to=%d\n", generation.ID, loaded.Statistics().Storage.Generation.ID)
	search(ctx, loaded, "query-v2", "after rollback")
}

func newDocument(id document.ID, text string) document.Document {
	return document.Document{
		ID: id,
		Fields: map[string]document.FieldData{
			"body": {Text: text},
		},
	}
}

func search(
	ctx context.Context,
	semanticService *service.Service,
	query string,
	label string,
) {
	result, err := semanticService.Search(ctx, query, service.SearchOptions{MaxResults: 1,
		EfSearch:        8,
		VisitLimit:      100,
		CandidateChunks: 10,
	})
	must(err)
	if len(result.Hits) == 0 {
		fmt.Printf("%s: no hits\n", label)
		return
	}
	fmt.Printf(
		"%s: doc=%s distance=%.0f\n",
		label,
		result.Hits[0].DocID,
		result.Hits[0].Distance,
	)
}

type persistenceEmbedder struct{}

func (persistenceEmbedder) Model() embedding.Model {
	return embedding.Model{
		ID: "persistence-example", Revision: "v1", Dimensions: 2, ContextTokens: 512,
		DocumentPrefix: "document: ", QueryPrefix: "query: ",
	}
}

func (persistenceEmbedder) Embed(
	_ context.Context,
	texts []string,
) ([][]float32, error) {
	result := make([][]float32, len(texts))
	for i, text := range texts {
		switch text {
		case "document: a-v1", "query: query-v1":
			result[i] = []float32{0, 1}
		case "document: a-v2", "query: query-v2":
			result[i] = []float32{4, 1}
		default:
			result[i] = []float32{10, 1}
		}
	}
	return result, nil
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

package persistence

import (
	"fmt"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func BenchmarkPersistenceRead(b *testing.B) {
	for _, chunks := range []int{1, 4} {
		b.Run(fmt.Sprintf("chunks=%d", chunks), func(b *testing.B) {
			ctx := b.Context()
			idx, err := index.New(index.Config{
				Dimensions: persistenceBenchmarkDimensions, Metric: vector.MetricL2Squared,
				Operational: index.OperationalLimits{
					Capacity:  index.CapacityLimits{MaxLiveVectors: 512, MaxSegments: 8},
					Ingestion: index.IngestionLimits{MaxChunksPerDocument: chunks},
					Search:    index.SearchLimits{MaxResults: 10, MaxCandidateChunks: 64, MaxChunksPerResult: 1},
				},
			})
			if err != nil {
				b.Fatal(err)
			}
			for segment := range 8 {
				for n := range 16 {
					id := document.ID(fmt.Sprintf("doc-%03d", segment*16+n))
					if n == 0 && segment > 0 {
						// Replace the same document in every subsequent segment,
						// leaving stale rows behind in all but the last one.
						id = "doc-000"
					}
					rows := make([]index.ChunkEmbedding, chunks)
					for c := range rows {
						v := make([]float32, persistenceBenchmarkDimensions)
						v[0], v[1] = float32(segment*16+n), float32(c)
						rows[c] = index.ChunkEmbedding{
							Ref:       index.Ref{ID: index.ChunkID(fmt.Sprint(c)), DocID: id, Field: document.DefaultField, EndByte: 1},
							Embedding: v,
						}
					}
					if n == 0 && segment > 0 {
						err = idx.ReplaceDocument(ctx, id, rows)
					} else {
						err = idx.AddDocument(ctx, id, rows)
					}
					if err != nil {
						b.Fatal(err)
					}
				}
				if err := idx.Commit(ctx, nil); err != nil {
					b.Fatal(err)
				}
			}
			root := b.TempDir()
			generation := Generation{}
			for range 2 {
				generation, err = Save(ctx, root, idx, SaveOptions{ExpectedCurrentGeneration: &generation})
				if err != nil {
					b.Fatal(err)
				}
			}
			b.Run("Load", func(b *testing.B) {
				for b.Loop() {
					if _, err := Load(ctx, root, LoadOptions{}); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("ReadCurrentMetadata", func(b *testing.B) {
				for b.Loop() {
					if _, err := ReadCurrentMetadata(ctx, root, Limits{}); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("PruneRetainBoth", func(b *testing.B) {
				for b.Loop() {
					if _, err := Prune(ctx, root, PruneOptions{RetainGenerations: 2}); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

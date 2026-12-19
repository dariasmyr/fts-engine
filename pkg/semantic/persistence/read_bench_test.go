package persistence

import (
	"fmt"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

func BenchmarkPersistenceRead(b *testing.B) {
	for _, chunks := range []int{1, 4} {
		b.Run(fmt.Sprintf("chunks=%d", chunks), func(b *testing.B) {
			ctx := b.Context()
			root := b.TempDir()
			store, err := Create(ctx, root, index.Config{
				Dimensions: persistenceBenchmarkDimensions,
				Operational: index.OperationalLimits{
					Capacity:  index.CapacityLimits{MaxLiveVectors: 512, MaxSegments: 8},
					Ingestion: index.IngestionLimits{MaxChunksPerDocument: chunks},
					Search:    index.SearchLimits{MaxResults: 10, MaxCandidateChunks: 64, MaxChunksPerResult: 1},
				},
			}, CreateOptions{})
			if err != nil {
				b.Fatal(err)
			}
			idx := store.Index()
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
						v[0], v[1] = float32(segment*16+n), float32(c+1)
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
				if err := idx.Commit(ctx); err != nil {
					b.Fatal(err)
				}
			}
			if _, err := Prune(ctx, root, PruneOptions{RetainGenerations: 2}); err != nil {
				b.Fatal(err)
			}
			b.Run("Open", func(b *testing.B) {
				for b.Loop() {
					if _, err := Open(ctx, root, OpenOptions{}); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("Inspect", func(b *testing.B) {
				for b.Loop() {
					if _, err := Inspect(ctx, root, Limits{}); err != nil {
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

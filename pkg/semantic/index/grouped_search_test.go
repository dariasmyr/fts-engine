package index

import (
	"cmp"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

func TestGlobalCandidateCutoffBreaksTiesByDocument(t *testing.T) {
	for _, order := range [][]document.ID{{"b", "a", "c"}, {"c", "b", "a"}} {
		i := newTestIndex(t)
		// One row per segment: the local HNSW cutoff cannot discard a tie.
		for _, id := range order {
			addTestDocument(t, i, id, testChunk(id, "same", 0, 0))
			mustCommit(t, i)
		}
		for range 100 {
			r, err := i.Search(t.Context(), [][]float32{{0, 0}}, 1, QueryConfig{CandidateChunks: 1})
			if err != nil {
				t.Fatal(err)
			}
			if len(r.Hits) != 1 || r.Hits[0].DocID != "a" || r.CandidateChunks != 1 || r.DistinctDocuments != 1 || r.HNSWSearches != 3 {
				t.Fatalf("order %v: %+v", order, r)
			}
		}
	}
}

func TestOrderedGroupingMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for trial := range 100 {
		var input []ChunkHit
		for j := range trial {
			input = append(input, ChunkHit{Ref: Ref{DocID: document.ID(fmt.Sprint(rng.Intn(7))), ID: ChunkID(fmt.Sprint(j))}, Distance: float64(rng.Intn(8))})
		}
		slices.SortFunc(input, compareChunkHits)
		k, capChunks := 1+rng.Intn(7), 1+rng.Intn(4)
		got, n, err := groupDocumentHits(t.Context(), input, k, capChunks)
		if err != nil {
			t.Fatal(err)
		}
		// Independent oracle: collect all chunks per document, then rank each list.
		byDoc := map[document.ID][]ChunkHit{}
		for _, h := range input {
			byDoc[h.Ref.DocID] = append(byDoc[h.Ref.DocID], h)
		}
		want := make([]DocumentHit, 0, len(byDoc))
		for id, hits := range byDoc {
			slices.SortFunc(hits, func(a, b ChunkHit) int {
				return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.Ref.ID, b.Ref.ID))
			})
			want = append(want, DocumentHit{DocID: id, Distance: hits[0].Distance, Chunks: hits[:min(capChunks, len(hits))]})
		}
		slices.SortFunc(want, func(a, b DocumentHit) int {
			return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.DocID, b.DocID))
		})
		want = want[:min(k, len(want))]
		if n != len(byDoc) || !reflect.DeepEqual(got, want) {
			t.Fatalf("trial %d: got %+v (%d), want %+v (%d)", trial, got, n, want, len(byDoc))
		}
	}
}

func BenchmarkMultiChunkGroupingSearch(b *testing.B) {
	const docs, chunks = 160, 4
	cfg := benchmarkConfig(docs*chunks, docs*chunks, 10)
	cfg.Operational.Ingestion.MaxChunksPerDocument = chunks
	cfg.Operational.Search.MaxChunksPerResult = 2
	i, err := New(cfg)
	if err != nil {
		b.Fatal(err)
	}
	for n := range docs {
		id := document.ID(fmt.Sprint(n))
		batch := make([]ChunkEmbedding, chunks)
		for j := range batch {
			batch[j] = benchmarkChunk(id, n*chunks+j)
			batch[j].Ref.Ordinal = uint32(j)
		}
		if err := i.AddDocument(b.Context(), id, batch); err != nil {
			b.Fatal(err)
		}
		if (n+1)%16 == 0 {
			if err := i.Commit(b.Context(), nil); err != nil {
				b.Fatal(err)
			}
		}
	}
	// Identical query chunks force the same retrievals to reach the global merge.
	q := benchmarkEmbedding(3)
	for _, budget := range []int{1, 16, 64} {
		b.Run(fmt.Sprintf("budget=%d", budget), func(b *testing.B) {
			for b.Loop() {
				r, err := i.Search(b.Context(), [][]float32{q, q}, 10, QueryConfig{CandidateChunks: budget})
				if err != nil || r.CandidateChunks != budget {
					b.Fatalf("candidates=%d, error=%v", r.CandidateChunks, err)
				}
			}
		})
	}
}

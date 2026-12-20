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

func TestSearchUsesFullBeamForDocumentGrouping(t *testing.T) {
	cfg := newTestIndex(t).Config()
	cfg.Operational.Capacity.MaxLiveVectors = 128
	cfg.Operational.Search.MaxEfSearch = 100
	cfg.Operational.SearchDefaults.EfSearch = 64
	cfg.Operational.SearchDefaults.VisitLimit = 128
	cfg.Operational.Search.MaxVisitLimit = 128
	cfg.Build.MaxNeighbors = 16
	cfg.Build.EfConstruction = 128
	idx, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for n := range 64 {
		id := document.ID(fmt.Sprintf("doc-%02d", n))
		addTestDocument(t, idx, id, testChunk(id, "a", float32(n), 64))
	}
	mustCommit(t, idx)
	for _, ef := range []int{0, 5, 64} {
		r, err := idx.Search(t.Context(), [][]float32{{0, 1}}, 50, QueryConfig{EfSearch: ef})
		if err != nil {
			t.Fatal(err)
		}
		want := 64
		if ef == 5 {
			want = 5
		}
		if len(r.Hits) != min(50, want) || r.CandidateChunks != want || r.Stats.AppliedEfSearch != want || r.HNSWSearches != 1 {
			t.Errorf("ef=%d: hits=%d candidates=%d stats=%+v", ef, len(r.Hits), r.CandidateChunks, r.Stats)
		}
	}
}

func TestSearchMergesAllSegmentsBeforeDocumentCutoff(t *testing.T) {
	for _, order := range [][]document.ID{{"b", "a", "c"}, {"c", "b", "a"}} {
		cfg := newTestIndex(t).Config()
		cfg.Operational.Search.MaxEfSearch = 1
		cfg.Operational.SearchDefaults.EfSearch = 1
		i, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		// One row per segment: the local HNSW cutoff cannot discard a tie.
		for _, id := range order {
			addTestDocument(t, i, id, testChunk(id, "same", 0, 1))
			mustCommit(t, i)
		}
		for _, maxResults := range []int{1, 2, 3} {
			r, err := i.Search(t.Context(), [][]float32{{0, 1}}, maxResults, QueryConfig{EfSearch: 1})
			if err != nil {
				t.Fatal(err)
			}
			if len(r.Hits) != maxResults || r.Hits[0].BestChunk.DocID != "a" || r.CandidateChunks != 3 || r.DistinctDocuments != 3 || r.HNSWSearches != 3 || r.GroupingIncomplete {
				t.Fatalf("order %v: %+v", order, r)
			}
		}
	}
}

func TestGroupingMatchesReference(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for trial := range 100 {
		var input []chunkHit
		for j := range trial {
			input = append(input, chunkHit{Ref: Ref{DocID: document.ID(fmt.Sprint(rng.Intn(7))), ID: ChunkID(fmt.Sprint(j))}, Distance: float64(rng.Intn(8))})
		}
		best := make(bestChunks)
		for _, hit := range input {
			best.add(hit)
		}
		maxResults := 1 + rng.Intn(7)
		got, err := best.topDocuments(t.Context(), maxResults)
		if err != nil {
			t.Fatal(err)
		}
		// Independent oracle: collect all chunks per document, then rank each list.
		byDoc := map[document.ID][]chunkHit{}
		for _, h := range input {
			byDoc[h.Ref.DocID] = append(byDoc[h.Ref.DocID], h)
		}
		want := make([]DocumentHit, 0, len(byDoc))
		for _, hits := range byDoc {
			slices.SortFunc(hits, func(a, b chunkHit) int {
				return cmp.Or(cmp.Compare(a.Distance, b.Distance), cmp.Compare(a.Ref.ID, b.Ref.ID))
			})
			want = append(want, DocumentHit{BestChunk: hits[0].Ref, BestChunkDistance: hits[0].Distance})
		}
		slices.SortFunc(want, func(a, b DocumentHit) int {
			return cmp.Or(cmp.Compare(a.BestChunkDistance, b.BestChunkDistance), cmp.Compare(a.BestChunk.DocID, b.BestChunk.DocID))
		})
		want = want[:min(maxResults, len(want))]
		if len(best) != len(byDoc) || !reflect.DeepEqual(got, want) {
			t.Fatalf("trial %d: got %+v (%d), want %+v (%d)", trial, got, len(best), want, len(byDoc))
		}
	}
}

func BenchmarkMultiChunkGroupingSearch(b *testing.B) {
	const docs, chunks = 160, 4
	cfg := benchmarkConfig(docs*chunks, docs*chunks, 10)
	cfg.Operational.Ingestion.MaxChunksPerDocument = chunks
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
			if err := i.Commit(b.Context()); err != nil {
				b.Fatal(err)
			}
		}
	}
	// Identical query chunks force the same retrievals to reach the global merge.
	q := benchmarkEmbedding(3)
	for _, ef := range []int{10, 16, 64} {
		b.Run(fmt.Sprintf("ef=%d", ef), func(b *testing.B) {
			for b.Loop() {
				r, err := i.Search(b.Context(), [][]float32{q, q}, 10, QueryConfig{EfSearch: ef})
				if err != nil || len(r.Hits) != 10 || r.HNSWSearches != 20 || r.CandidateChunks > ef*10 || r.Stats.VisitedNodes > docs*chunks {
					b.Fatalf("result=%+v, error=%v", r, err)
				}
			}
		})
	}
}

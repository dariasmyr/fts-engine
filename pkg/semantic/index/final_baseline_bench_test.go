package index

import (
	"fmt"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

func BenchmarkSegmentQueryMatrix(b *testing.B) {
	const docs = 480
	for _, segments := range []int{1, 10, 16} {
		cfg := benchmarkConfig(docs, docs, segments)
		cfg.Operational.Search.MaxQueryChunks = 2
		idx, err := New(cfg)
		if err != nil {
			b.Fatal(err)
		}
		for i := range segments {
			addBenchmarkDocuments(b, idx, i*(docs/segments), docs/segments)
			if err := idx.Commit(b.Context()); err != nil {
				b.Fatal(err)
			}
		}
		queries := [][]float32{benchmarkEmbedding(0), benchmarkEmbedding(7)}
		for _, q := range []int{1, 2} {
			b.Run(fmt.Sprintf("S=%d/Q=%d", segments, q), func(b *testing.B) {
				var r DocumentSearchResult
				for b.Loop() {
					r, err = idx.Search(b.Context(), queries[:q], 10, QueryConfig{EfSearch: 16})
					if err != nil {
						b.Fatal(err)
					}
				}
				if len(r.Hits) == 0 || r.HNSWSearches != segments*q {
					b.Fatalf("hits=%d searches=%d", len(r.Hits), r.HNSWSearches)
				}
				b.ReportMetric(float64(r.HNSWSearches), "searches/op")
				b.ReportMetric(float64(r.Stats.VisitedNodes), "visited/op")
			})
		}
	}
}

func BenchmarkBlockedMerge(b *testing.B) {
	ctx := b.Context()
	i := newBenchmarkIndex(b, 256, 256, 2)
	for s := range 2 {
		addBenchmarkDocuments(b, i, 128*s, 128)
		if err := i.Commit(ctx); err != nil {
			b.Fatal(err)
		}
	}
	for n := range 64 {
		if err := i.DeleteDocument(ctx, document.ID(fmt.Sprintf("doc-%06d", n))); err != nil {
			b.Fatal(err)
		}
	}
	if err := i.Commit(ctx); err != nil {
		b.Fatal(err)
	}
	base, err := capture(ctx, i)
	if err != nil {
		b.Fatal(err)
	}
	opts := CompactOptions{Policy: &CompactionPolicy{MergeSegmentThreshold: 2, StaleRowThreshold: 64, MaxRebuildRows: 64}}
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		idx, err := restore(ctx, base)
		if err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		sel, err := idx.Compact(ctx, opts)
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}
		b.ReportMetric(float64(sel.Selection.LiveRows), "rebuilt-rows/op")
		b.ReportMetric(float64(64-idx.Statistics().StaleVectors), "reclaimed-rows/op")
		hits := 0
		for n := 64; n < 256; n++ {
			r, err := idx.Search(ctx, [][]float32{benchmarkEmbedding(n)}, 1, QueryConfig{})
			if err != nil {
				b.Fatal(err)
			}
			if len(r.Hits) > 0 && r.Hits[0].BestChunk.DocID == document.ID(fmt.Sprintf("doc-%06d", n)) {
				hits++
			}
		}
		b.ReportMetric(float64(hits)/192, "self-recall@1")
	}
}

func BenchmarkPolicyPass(b *testing.B) {
	for _, threshold := range []int{0, 10} {
		b.Run(fmt.Sprintf("mergeAt=%d", threshold), func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				idx := newBenchmarkIndex(b, 160, 160, 10)
				for i := range 10 {
					addBenchmarkDocuments(b, idx, i*16, 16)
					if err := idx.Commit(b.Context()); err != nil {
						b.Fatal(err)
					}
				}
				b.StartTimer()
				r, err := idx.Compact(b.Context(), CompactOptions{Policy: &CompactionPolicy{MergeSegmentThreshold: threshold}})
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				want := 0
				if threshold != 0 {
					want = 32
				}
				if r.Selection.LiveRows != want {
					b.Fatalf("rebuilt %d, want %d", r.Selection.LiveRows, want)
				}
				b.ReportMetric(float64(r.Selection.LiveRows), "rebuilt-rows/op")
			}
		})
	}
}

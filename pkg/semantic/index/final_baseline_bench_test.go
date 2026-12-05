package index

import (
	"fmt"
	"testing"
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
			if err := idx.Commit(b.Context(), nil); err != nil {
				b.Fatal(err)
			}
		}
		queries := [][]float32{benchmarkEmbedding(0), benchmarkEmbedding(7)}
		for _, q := range []int{1, 2} {
			b.Run(fmt.Sprintf("S=%d/Q=%d", segments, q), func(b *testing.B) {
				var r DocumentSearchResult
				for b.Loop() {
					r, err = idx.Search(b.Context(), queries[:q], 10, QueryConfig{CandidateChunks: 16})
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

func BenchmarkPolicyPass(b *testing.B) {
	for _, threshold := range []int{0, 10} {
		b.Run(fmt.Sprintf("mergeAt=%d", threshold), func(b *testing.B) {
			for range b.N {
				b.StopTimer()
				idx := newBenchmarkIndex(b, 160, 160, 10)
				for i := range 10 {
					addBenchmarkDocuments(b, idx, i*16, 16)
					if err := idx.Commit(b.Context(), nil); err != nil {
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
				if r.LiveRows != want {
					b.Fatalf("rebuilt %d, want %d", r.LiveRows, want)
				}
				b.ReportMetric(float64(r.LiveRows), "rebuilt-rows/op")
			}
		})
	}
}

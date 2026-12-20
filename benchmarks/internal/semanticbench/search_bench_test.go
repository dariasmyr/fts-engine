package semanticbench

import (
	"fmt"
	"testing"
)

func BenchmarkSearch(b *testing.B) {
	a, cfg := searchFixture(b)
	idx, d := a.store.Index(), a.data
	k := *maxResults
	buildRepr := reprName(a.meta.Config.Representation)
	load := reprName(idx.Config().Representation)
	name := fmt.Sprintf("segments=%d/build=%s/load=%s/ef=%d/k=%d/visits=%d", a.meta.Stats.Segments,
		buildRepr, load, cfg.EfSearch, k, cfg.VisitLimit)
	b.Run(name, func(b *testing.B) {
		ctx := b.Context()
		for i, q := range d.Queries {
			result, err := idx.Search(ctx, q, k, cfg)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := matches(result.Hits, d.Truth[i][:k]); err != nil {
				b.Fatalf("query %d: %v", i, err)
			}
		}
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			if _, err := idx.Search(ctx, d.Queries[i], k, cfg); err != nil {
				b.Fatal(err)
			}
			i++
			if i == len(d.Queries) {
				i = 0
			}
		}
	})
}

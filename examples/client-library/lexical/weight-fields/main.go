package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
)

func main() {
	ctx := context.Background()
	docs := []document.Document{
		{
			ID: "doc-title",
			Fields: map[string]document.FieldData{
				"title":    {Text: "postgres backup"},
				"abstract": {Text: "short guide"},
			},
		},
		{
			ID: "doc-abstract",
			Fields: map[string]document.FieldData{
				"title":    {Text: "database guide"},
				"abstract": {Text: "postgres backup postgres backup postgres backup"},
			},
		},
	}

	baseline := newEngine(fts.WithScorer(fts.BM25()))
	weighted := newEngine(fts.WithRankProfile(fts.RankProfile{
		Name: "docs",
		Base: fts.BM25(),
		FieldWeights: fts.FieldWeights{
			"title":    3.0,
			"abstract": 1.0,
		},
	}))

	for _, engine := range []*fts.Service{baseline, weighted} {
		for _, doc := range docs {
			if err := engine.Index(ctx, doc); err != nil {
				panic(err)
			}
		}
	}

	printResults(ctx, "baseline BM25", baseline)
	printResults(ctx, "rank profile title=3 abstract=1", weighted)
}

func newEngine(opts ...*fts.Option) *fts.Service {
	return fts.NewMultiField(func(string) (fts.MutableIndex, error) {
		return slicedradix.New(), nil
	}, fts.WordKeys, opts...)
}

func printResults(ctx context.Context, label string, engine *fts.Service) {
	res, err := engine.SearchText(ctx, "postgres backup", fts.SearchOptions{MaxResults: 10})
	if err != nil {
		panic(err)
	}

	fmt.Println(label)
	for i, item := range res.Results {
		fmt.Printf("%d. id=%s score=%.4f unique=%d total=%d\n", i+1, item.ID, item.Score, item.UniqueMatches, item.TotalMatches)
	}
	fmt.Println()
}

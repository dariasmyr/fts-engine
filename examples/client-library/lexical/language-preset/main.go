package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/ftspreset"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
)

func main() {
	engine := fts.New(
		slicedradix.New(),
		fts.WordKeys,
		ftspreset.Multilingual(),
	)

	_ = engine.Index(context.Background(), document.Document{ID: "doc-1", Fields: map[string]document.FieldData{document.DefaultField: {Text: "Hotels in France and отели в России"}}})
	_ = engine.Index(context.Background(), document.Document{ID: "doc-2", Fields: map[string]document.FieldData{document.DefaultField: {Text: "Hotel market overview"}}})

	res, err := engine.SearchText(context.Background(), "отели hotel", fts.SearchOptions{MaxResults: 10})
	if err != nil {
		panic(err)
	}

	fmt.Printf("results=%d\n", res.TotalResultsCount)
	for _, item := range res.Results {
		fmt.Printf("id=%s unique=%d total=%d\n", item.ID, item.UniqueMatches, item.TotalMatches)
	}
}

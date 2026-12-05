package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
)

func main() {
	engine := fts.New(slicedradix.New(), fts.WordKeys)

	_ = engine.Index(context.Background(), document.Document{ID: "doc-1", Fields: map[string]document.FieldData{document.DefaultField: {Text: "Wikipedia: Rosa is a French hotel barge"}}})
	_ = engine.Index(context.Background(), document.Document{ID: "doc-2", Fields: map[string]document.FieldData{document.DefaultField: {Text: "Rosa runs hotel operations in France"}}})

	res, err := engine.SearchText(context.Background(), "french hotel", fts.SearchOptions{MaxResults: 10})
	if err != nil {
		panic(err)
	}

	fmt.Printf("results=%d\n", res.TotalResultsCount)
	for _, item := range res.Results {
		fmt.Printf("id=%s unique=%d total=%d\n", item.ID, item.UniqueMatches, item.TotalMatches)
	}
}

package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/filter"
	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
	"github.com/dariasmyr/fts-engine/v2/pkg/textproc"
)

func main() {
	pipe, err := textproc.NewNamedPipeline(
		"custom-options",
		textproc.AlnumTokenizer{},
		textproc.LowercaseFilter{},
		textproc.MinLengthOrNumericFilter{MinLength: 2},
	)
	if err != nil {
		panic(err)
	}

	bloom := filter.NewBloomFilter(100_000, 10, 7)

	engine := fts.New(
		slicedradix.New(),
		fts.WordKeys,
		fts.WithPipeline(pipe),
		fts.WithFilter(bloom),
	)

	_ = engine.Index(context.Background(), document.Document{ID: "doc-1", Fields: map[string]document.FieldData{document.DefaultField: {Text: "Search with custom index"}}})
	_ = engine.Index(context.Background(), document.Document{ID: "doc-2", Fields: map[string]document.FieldData{document.DefaultField: {Text: "Another searchable document"}}})

	res, err := engine.SearchText(context.Background(), "searchable", fts.SearchOptions{MaxResults: 5})
	if err != nil {
		panic(err)
	}

	fmt.Printf("results=%d\n", res.TotalResultsCount)
	for _, item := range res.Results {
		fmt.Printf("id=%s unique=%d total=%d\n", item.ID, item.UniqueMatches, item.TotalMatches)
	}
}

package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/flat"
	"github.com/dariasmyr/fts-engine/v2/pkg/textproc"
)

func main() {
	ctx := context.Background()
	pipeline := textproc.ObservabilityPipeline()
	engine := fts.New(flat.New(), fts.WordKeys, fts.WithPipeline(pipeline))

	docs := []document.Document{
		{ID: "event-1", Fields: map[string]document.FieldData{document.DefaultField: {Text: "checkout-api/v2 failed with io.EOF from 10.0.0.1"}}},
		{ID: "event-2", Fields: map[string]document.FieldData{document.DefaultField: {Text: "payments-api/v1 returned timeout from 10.0.0.2"}}},
	}
	for _, doc := range docs {
		if err := engine.Index(ctx, doc); err != nil {
			panic(err)
		}
	}

	res, err := engine.SearchQuery(ctx, fts.TermQuery{Term: "io.EOF"}, fts.SearchOptions{MaxResults: 10})
	if err != nil {
		panic(err)
	}
	for _, item := range res.Results {
		fmt.Println(item.ID)
	}
}

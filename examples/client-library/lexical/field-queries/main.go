package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
)

func main() {
	engine := fts.NewMultiField(func(string) (fts.MutableIndex, error) {
		return slicedradix.New(), nil
	}, fts.WordKeys)

	ctx := context.Background()
	index := func(id string, fields map[string]string) {
		docFields := make(map[string]document.FieldData, len(fields))
		for name, value := range fields {
			docFields[name] = document.FieldData{Text: value}
		}
		if err := engine.Index(ctx, document.Document{ID: document.ID(id), Fields: docFields}); err != nil {
			panic(err)
		}
	}

	index("doc-1", map[string]string{
		"title":    "Distributed systems",
		"abstract": "Raft consensus protocol",
	})
	index("doc-2", map[string]string{
		"title":    "Distributed storage",
		"abstract": "Replication overview",
	})
	index("doc-3", map[string]string{
		"title":    "Distributed systems draft",
		"abstract": "Draft Raft consensus notes",
	})

	fmt.Printf("fields=%v\n", engine.Fields())

	res, err := engine.SearchQuery(ctx, &fts.BooleanQuery{Clauses: []fts.BoolClause{
		fts.MustClause(fts.TermQuery{Field: "title", Term: "distributed"}),
		fts.ShouldClause(fts.TermQuery{Field: "abstract", Term: "consensus"}),
		fts.MustNotClause(fts.TermQuery{Field: "abstract", Term: "draft"}),
	}}, fts.SearchOptions{MaxResults: 10})
	if err != nil {
		panic(err)
	}

	fmt.Printf("results=%d\n", res.TotalResultsCount)
	for _, item := range res.Results {
		fmt.Printf("id=%s unique=%d total=%d\n", item.ID, item.UniqueMatches, item.TotalMatches)
	}
}

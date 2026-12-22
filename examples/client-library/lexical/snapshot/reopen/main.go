package main

import (
	"context"
	"fmt"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	ftspersist "github.com/dariasmyr/fts-engine/v2/pkg/fts/persistence"
	"github.com/dariasmyr/fts-engine/v2/pkg/ftsbuiltin"
)

func main() {
	registry, err := ftsbuiltin.NewSnapshotRegistry()
	if err != nil {
		panic(err)
	}

	loaded, err := ftspersist.LoadSnapshot(ftspersist.SnapshotPaths{
		IndexPath:  "./data/segments/default.index.fidx",
		FilterPath: "./data/segments/default.filter.fidx",
	}, fts.WordKeys, ftspersist.SnapshotLoadOptions{Registry: registry}, fts.WithScorer(fts.BM25()))
	if err != nil {
		panic(err)
	}
	defer func() {
		if err := loaded.Close(); err != nil {
			panic(err)
		}
	}()

	restored := loaded.Service

	// Snapshot restore stays writable, so we can keep indexing after load.
	if err := restored.Index(context.Background(), document.Document{ID: "doc-2", Fields: map[string]document.FieldData{document.DefaultField: {Text: "restored snapshot stays writable"}}}); err != nil {
		panic(err)
	}

	res, err := restored.SearchText(context.Background(), "snapshot", fts.SearchOptions{MaxResults: 10})
	if err != nil {
		panic(err)
	}

	fmt.Println(res.TotalResultsCount)
}

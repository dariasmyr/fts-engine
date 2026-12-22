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

	loaded, err := ftspersist.LoadSnapshotData(ftspersist.SnapshotPaths{
		IndexPath:  "./data/segments/default.index.fidx",
		FilterPath: "./data/segments/default.filter.fidx",
	}, ftspersist.SnapshotLoadOptions{Registry: registry})
	if err != nil {
		panic(err)
	}
	defer func() {
		if err := loaded.Close(); err != nil {
			panic(err)
		}
	}()

	// Low-level restore keeps full control over optional restore options.
	restored := fts.New(
		loaded.Index,
		fts.WordKeys,
		fts.WithFilter(loaded.Filter),
		fts.WithScorer(fts.BM25()),
		fts.WithCollectionStatsSnapshot(loaded.CollectionStats),
		fts.WithDocRegistrySnapshot(loaded.Registry),
		fts.WithTombstonesSnapshot(loaded.Tombstones),
	)

	if err := restored.Index(context.Background(), document.Document{ID: "doc-2", Fields: map[string]document.FieldData{document.DefaultField: {Text: "restored snapshot stays writable"}}}); err != nil {
		panic(err)
	}

	res, err := restored.SearchText(context.Background(), "snapshot", fts.SearchOptions{MaxResults: 10})
	if err != nil {
		panic(err)
	}

	fmt.Println(res.TotalResultsCount)
}

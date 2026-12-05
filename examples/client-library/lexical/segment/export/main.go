package main

import (
	"context"
	"os"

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

	if err := os.MkdirAll("./data/segments", 0755); err != nil {
		panic(err)
	}

	idx, err := ftsbuiltin.BuildIndex("slicedradix")
	if err != nil {
		panic(err)
	}

	flt, err := ftsbuiltin.BuildFilter("bloom", ftsbuiltin.FilterOptions{
		BloomExpectedItems: 1_000_000,
		BloomBitsPerItem:   10,
		BloomK:             7,
	})
	if err != nil {
		panic(err)
	}

	// Enable scorer so collection stats are populated and can be persisted with the segment manifest.
	svc := fts.New(idx, fts.WordKeys, fts.WithFilter(flt), fts.WithScorer(fts.BM25()))
	if err := svc.Index(context.Background(), document.Document{ID: "doc-1", Fields: map[string]document.FieldData{document.DefaultField: {Text: "snapshot with bloom filter"}}}); err != nil {
		panic(err)
	}

	if err := ftspersist.SaveSegment(context.Background(), ftspersist.SegmentPaths{Dir: "./data/segments/default"}, svc, "bloom", ftspersist.SaveOptions{SyncFile: true, Registry: registry}); err != nil {
		panic(err)
	}
}

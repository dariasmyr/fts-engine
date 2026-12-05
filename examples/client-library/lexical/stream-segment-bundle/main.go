package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/fts"
	"github.com/dariasmyr/fts-engine/v2/pkg/index/slicedradix"
	"github.com/dariasmyr/fts-engine/v2/pkg/posting"
	"github.com/dariasmyr/fts-engine/v2/pkg/segmentbundle"
	"github.com/dariasmyr/fts-engine/v2/pkg/textproc"
)

func main() {
	if err := run(os.Stdout); err != nil {
		panic(err)
	}
}

func run(out io.Writer) error {
	ctx := context.Background()
	pipeline := textproc.ObservabilityPipeline()
	service := fts.New(slicedradix.New(), fts.WordKeys, fts.WithPipeline(pipeline))
	if err := service.Index(ctx, document.Document{
		ID: "doc-1",
		Fields: map[string]document.FieldData{
			document.DefaultField: {Text: "stream bundle example"},
		},
	}); err != nil {
		return err
	}

	index, _ := service.SnapshotComponents()
	source, ok := index.(posting.Exporter)
	if !ok {
		return fmt.Errorf("index does not implement posting.Exporter")
	}
	descriptors, err := service.PipelineDescriptors()
	if err != nil {
		return err
	}
	keyGenerator := fts.NewKeyGeneratorDescriptor("word-keys", 1)

	var blob bytes.Buffer
	if err := segmentbundle.SaveBundle(
		&blob,
		source,
		service.SnapshotCollectionStats(),
		service.SnapshotRegistry(),
		service.SnapshotTombstones(),
		segmentbundle.BundleSaveOptions{Pipelines: descriptors, KeyGenerator: &keyGenerator},
	); err != nil {
		return err
	}

	bundle, err := segmentbundle.LoadBundle(bytes.NewReader(blob.Bytes()))
	if err != nil {
		return err
	}
	restored, err := segmentbundle.RestoreService(bundle, fts.WordKeys, fts.WithPipeline(pipeline))
	if err != nil {
		return err
	}

	result, err := restored.SearchText(ctx, "bundle", fts.SearchOptions{MaxResults: 10})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "bundle_bytes=%d results=%d\n", blob.Len(), result.TotalResultsCount)
	return err
}

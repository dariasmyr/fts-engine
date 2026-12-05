package index

import (
	"context"
	"testing"
)

func BenchmarkSave(b *testing.B) {
	const (
		documents    = 4096
		segmentCount = 8
	)
	ctx := context.Background()
	index := newBenchmarkIndex(b, documents, documents, segmentCount+1)
	documentsPerSegment := documents / segmentCount
	for segment := range segmentCount {
		addBenchmarkDocuments(
			b,
			index,
			segment*documentsPerSegment,
			documentsPerSegment,
		)
		if err := index.Commit(ctx, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := index.Snapshot(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRestore(b *testing.B) {
	const (
		documents    = 4096
		segmentCount = 8
	)
	index := newBenchmarkIndex(b, documents, documents, segmentCount+1)
	documentsPerSegment := documents / segmentCount
	for segment := range segmentCount {
		addBenchmarkDocuments(
			b,
			index,
			segment*documentsPerSegment,
			documentsPerSegment,
		)
		if err := index.Commit(context.Background(), nil); err != nil {
			b.Fatal(err)
		}
	}
	snapshot, err := index.Snapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := Restore(context.Background(), snapshot); err != nil {
			b.Fatal(err)
		}
	}
}

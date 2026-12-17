package index

import (
	"context"
	"testing"
)

func BenchmarkIndexDocumentIDs(b *testing.B) {
	const (
		documents    = 4096
		segmentCount = 8
	)
	index := newBenchmarkIndex(b, documents, documents, segmentCount+1)
	documentsPerSegment := documents / segmentCount
	for segment := range segmentCount {
		addBenchmarkDocuments(b, index, segment*documentsPerSegment, documentsPerSegment)
		if err := index.Commit(context.Background(), nil); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	for b.Loop() {
		documentIDs, err := index.DocumentIDs(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		if len(documentIDs) != documents {
			b.Fatalf("DocumentIDs() returned %d IDs, want %d", len(documentIDs), documents)
		}
	}
}

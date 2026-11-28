package semantic

import (
	"context"
	"testing"
)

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
		if err := index.Commit(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
	state, err := index.ExportState(context.Background())
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := Restore(context.Background(), *state); err != nil {
			b.Fatal(err)
		}
	}
}

package index

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
)

const (
	persistenceBenchmarkDimensions = 16
	persistenceBenchmarkDocuments  = 256
)

// Time snapshot creation and the storage writer without rebuilding HNSW.
// Only the test fixture can supply all rows of an already committed index.
func benchmarkSnapshotWrite(b *testing.B, root string, idx Index, pipeline *PipelineContract, limits Limits) {
	b.Helper()
	cfg, err := newSettings(limits)
	if err != nil {
		b.Fatal(err)
	}
	snapshot, err := capture(b.Context(), idx)
	if err != nil {
		b.Fatal(err)
	}
	if _, err := saveSnapshot(b.Context(), root, snapshot, pipeline, Generation{}, cfg); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkSave(b *testing.B) {
	idx := newPersistenceBenchmarkIndex(b)
	parent := b.TempDir()

	b.ReportAllocs()
	b.ResetTimer()
	for n := range b.N {
		b.StopTimer()
		root := filepath.Join(parent, fmt.Sprintf("save-%06d", n))
		if err := os.Mkdir(root, 0o700); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		benchmarkSnapshotWrite(b, root, idx, nil, Limits{})
		b.StopTimer()
		if err := os.RemoveAll(root); err != nil {
			b.Fatal(err)
		}
	}
}

func newPersistenceBenchmarkIndex(tb testing.TB) Index {
	tb.Helper()
	idx, err := New(Config{
		Dimensions: persistenceBenchmarkDimensions,

		Operational: OperationalLimits{
			Capacity:  CapacityLimits{MaxLiveVectors: persistenceBenchmarkDocuments},
			Ingestion: IngestionLimits{MaxChunksPerDocument: 1},
			Search:    SearchLimits{MaxResults: 10, MaxCandidateChunks: 64, MaxChunksPerResult: 1},
		},
	})
	if err != nil {
		tb.Fatal(err)
	}
	for n := range persistenceBenchmarkDocuments {
		docID := document.ID(fmt.Sprintf("doc-%06d", n))
		values := make([]float32, persistenceBenchmarkDimensions)
		for dimension := range values {
			values[dimension] = float32(math.Sin(float64((n + 1) * (dimension + 1))))
		}
		if err := idx.AddDocument(context.Background(), docID, []ChunkEmbedding{{
			Ref: Ref{
				ID: ChunkID(fmt.Sprintf("chunk-%06d", n)), DocID: docID,
				Field: document.DefaultField, EndByte: 1,
			},
			Embedding: values,
		}}); err != nil {
			tb.Fatal(err)
		}
	}
	if err := idx.Commit(context.Background()); err != nil {
		tb.Fatal(err)
	}
	return idx
}

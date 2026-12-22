package service_test

import (
	"context"
	"errors"
	"fmt"

	"os"
	"path/filepath"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

const (
	persistenceBenchmarkDimensions = 16
	persistenceBenchmarkDocuments  = 256
)

func BenchmarkServiceOpen(b *testing.B) {
	ctx := context.Background()
	root := filepath.Join(b.TempDir(), "service")
	if err := os.Mkdir(root, 0o700); err != nil {
		b.Fatal(err)
	}
	client := persistenceBenchmarkClient(b)
	newPersistenceBenchmarkService(b, client, 1, root)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		loaded, err := service.Open(ctx, client, service.OpenOptions{Path: root})
		if err != nil {
			b.Fatal(err)
		}
		if loaded == nil {
			b.Fatal("Open() returned nil service")
		}
	}
}

func BenchmarkPersistentServiceCommit(b *testing.B) {
	ctx := b.Context()
	svc := newPersistenceBenchmarkService(b, persistenceBenchmarkClient(b), 1, b.TempDir())
	b.ReportAllocs()
	for b.Loop() {
		if err := svc.ReplaceDocument(ctx, document.Document{ID: "doc-000000", Fields: map[string]document.FieldData{document.DefaultField: {Text: "replacement"}}}); err != nil {
			b.Fatal(err)
		}
		if err := svc.Commit(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkIncrementalSaveReusedSegments(b *testing.B) {
	for _, segmentCount := range []int{1, 8, 16} {
		b.Run(fmt.Sprintf("segments=%d", segmentCount), func(b *testing.B) {
			ctx := context.Background()
			root := b.TempDir()
			client := persistenceBenchmarkClient(b)
			svc := newPersistenceBenchmarkService(b, client, segmentCount, root)
			before := benchmarkDirectoryBytes(b, root)
			verifiedBytes := benchmarkDirectoryBytes(b, filepath.Join(root, "objects", "segments"))
			operations := 0
			b.ReportAllocs()
			for b.Loop() {
				// Advance the allocation cursor without changing any committed segment.
				id := document.ID("temporary")
				if err := svc.AddDocument(ctx, document.Document{ID: id, Fields: map[string]document.FieldData{document.DefaultField: {Text: "temporary"}}}); err != nil {
					b.Fatal(err)
				}
				if err := svc.DeleteDocument(ctx, id); err != nil {
					b.Fatal(err)
				}
				if err := svc.Commit(ctx); err != nil {
					b.Fatal(err)
				}
				operations++
			}
			after := benchmarkDirectoryBytes(b, root)
			b.ReportMetric(float64(segmentCount), "segments")
			b.ReportMetric(float64(after-before)/float64(operations), "retained-bytes/op")
			b.ReportMetric(float64(verifiedBytes), "verified-bytes/op")
		})
	}
}

func BenchmarkServiceOpenSegments(b *testing.B) {
	for _, segmentCount := range []int{1, 8, 16} {
		b.Run(fmt.Sprintf("segments=%d", segmentCount), func(b *testing.B) {
			ctx := context.Background()
			root := b.TempDir()
			client := persistenceBenchmarkClient(b)
			newPersistenceBenchmarkService(b, client, segmentCount, root)
			b.Run("matching-model", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					loaded, err := service.Open(ctx, client, service.OpenOptions{Path: root})
					if err != nil {
						b.Fatal(err)
					}
					if loaded == nil {
						b.Fatal("Open() returned nil service")
					}
				}
				b.ReportMetric(float64(segmentCount), "segments")
			})

			mismatch := persistenceBenchmarkMismatchClient(b)
			b.Run("mismatched-model", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					_, err := service.Open(ctx, mismatch, service.OpenOptions{Path: root})
					if !errors.Is(err, service.ErrModelServiceUnavailable) {
						b.Fatalf("Open() error = %v, want ErrModelServiceUnavailable", err)
					}
				}
				b.ReportMetric(float64(segmentCount), "segments")
			})
		})
	}
}

func persistenceBenchmarkClient(tb testing.TB) embedding.Client {
	tb.Helper()
	client, err := embedding.NewClient(embedding.Model{
		ID: "persistence-benchmark", Revision: "v1",
		Dimensions: persistenceBenchmarkDimensions, ContextTokens: 512,
	}, func(_ context.Context, texts []string) ([][]float32, error) {
		vectors := make([][]float32, len(texts))
		for n, text := range texts {
			seed := 0
			for _, value := range []byte(text) {
				seed = (seed*31 + int(value)) % 1009
			}
			values := make([]float32, persistenceBenchmarkDimensions)
			for dimension := range values {
				values[dimension] = float32((seed+1)*(dimension+3)%101+1) / 101
			}
			vectors[n] = values
		}
		return vectors, nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	return client
}

func persistenceBenchmarkMismatchClient(tb testing.TB) embedding.Client {
	tb.Helper()
	client, err := embedding.NewClient(embedding.Model{
		ID: "persistence-benchmark", Revision: "other-revision",
		Dimensions: persistenceBenchmarkDimensions, ContextTokens: 512,
	}, func(context.Context, []string) ([][]float32, error) {
		return nil, errors.New("mismatched benchmark client must not embed")
	})
	if err != nil {
		tb.Fatal(err)
	}
	return client
}

func newPersistenceBenchmarkService(
	tb testing.TB,
	client embedding.Client,
	segmentCount int, root string,
) *service.Service {
	tb.Helper()
	config := persistenceBenchmarkConfig(tb, client)
	config.Persistence = &service.PersistenceConfig{Path: root}
	config.Index.Operational.Capacity.MaxSegments = segmentCount + 1
	service, err := service.New(tb.Context(), client, config)
	if err != nil {
		tb.Fatal(err)
	}
	documentsPerSegment := persistenceBenchmarkDocuments / segmentCount
	for segment := range segmentCount {
		for offset := range documentsPerSegment {
			n := segment*documentsPerSegment + offset
			docID := document.ID(fmt.Sprintf("doc-%06d", n))
			if err := service.AddDocument(context.Background(), document.Document{
				ID: docID,
				Fields: map[string]document.FieldData{
					document.DefaultField: {Text: string(docID)},
				},
			}); err != nil {
				tb.Fatal(err)
			}
		}
		if err := service.Commit(context.Background()); err != nil {
			tb.Fatal(err)
		}
	}
	return service
}

func benchmarkDirectoryBytes(tb testing.TB, root string) int64 {
	tb.Helper()
	var total int64
	err := filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	if err != nil {
		tb.Fatal(err)
	}
	return total
}

func persistenceBenchmarkConfig(tb testing.TB, client embedding.Client) service.Config {
	tb.Helper()
	config, err := service.DefaultConfig(client.Model())
	if err != nil {
		tb.Fatal(err)
	}
	return config
}

package persistence

import (
	"fmt"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func BenchmarkStoreCompact(b *testing.B) {
	for name, repr := range map[string]vector.Representation{"Float32": vector.Float32, "Int8": vector.Int8} {
		b.Run(name, func(b *testing.B) {
			ctx := b.Context()
			cfg := newPersistenceBenchmarkIndex(b).Config()
			cfg.Representation = repr
			cfg.Dimensions = 768
			s, err := Create(ctx, b.TempDir(), cfg, CreateOptions{})
			if err != nil {
				b.Fatal(err)
			}
			row := make([]float32, cfg.Dimensions)
			for i := range persistenceBenchmarkDocuments {
				for j := range row {
					row[j] = float32((i+3)*(j+7)%131 - 65)
				}
				if err := stageTestDocument(ctx, s.Index(), document.ID(fmt.Sprint(i)), row); err != nil {
					b.Fatal(err)
				}
				if (i+1)%128 == 0 {
					if err := s.Index().Commit(ctx); err != nil {
						b.Fatal(err)
					}
				}
			}
			base := s.Status().Generation
			fileSize, err := vector.FileSize(128, cfg.Dimensions)
			if err != nil {
				b.Fatal(err)
			}
			var scanned uint64
			countScan := func(step checkpoint) error {
				if step == checkpointReadCanonical {
					scanned += fileSize
				}
				return nil
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				s.cfg.checkpoints.afterStep = countScan
				if result, err := s.Index().Compact(ctx, index.CompactOptions{}); err != nil || !result.Changed {
					b.Fatal(result, err)
				}
				b.StopTimer()
				if err := RestoreGeneration(ctx, s.root, RestoreGenerationOptions{Generation: base}); err != nil {
					b.Fatal(err)
				}
				if _, err := Prune(ctx, s.root, PruneOptions{RetainGenerations: 3}); err != nil {
					b.Fatal(err)
				}
				s, err = Open(ctx, s.root, OpenOptions{Representation: repr})
				if err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(scanned)/float64(b.N), "SVEC-read-B/op")
		})
	}
}

package semanticpersist

import (
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkPersistenceCorpus uses a prebuilt persistence root. Save and Prune
// modify only private copies; corpus generation and setup are not timed.
func BenchmarkPersistenceCorpus(b *testing.B) {
	source := os.Getenv("FTS_PERSISTENCE_BENCH_ROOT")
	if source == "" {
		b.Skip("set FTS_PERSISTENCE_BENCH_ROOT to an absolute path to a persisted corpus")
	}
	if !filepath.IsAbs(source) {
		b.Fatal("FTS_PERSISTENCE_BENCH_ROOT must be an absolute path")
	}
	// These are the demo's explicit large-corpus limits, not new defaults.
	limits := Limits{MaxFileBytes: 1 << 30, MaxOpenBytes: 8 << 30}
	b.Run("Load", func(b *testing.B) {
		for b.Loop() {
			if _, err := Load(b.Context(), source, LoadOptions{Limits: limits}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ReadCurrentMetadata", func(b *testing.B) {
		for b.Loop() {
			if _, err := ReadCurrentMetadata(b.Context(), source, limits); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("PruneVerifyCurrent", func(b *testing.B) {
		root := copyBenchmarkCorpus(b, source)
		options := PruneOptions{Limits: limits, RetainGenerations: 1}
		// Drop any history before timing so every iteration verifies the same files.
		if _, err := Prune(b.Context(), root, options); err != nil {
			b.Fatal(err)
		}
		for b.Loop() {
			if _, err := Prune(b.Context(), root, options); err != nil {
				b.Fatal(err)
			}
		}
	})
	for _, name := range []string{"SaveNew", "SaveReuse"} {
		b.Run(name, func(b *testing.B) {
			info, err := ReadCurrentMetadata(b.Context(), source, limits)
			if err != nil {
				b.Fatal(err)
			}
			loaded, err := Load(b.Context(), source, LoadOptions{Limits: limits})
			if err != nil {
				b.Fatal(err)
			}
			var root string
			var expected Generation
			if name == "SaveReuse" {
				root = copyBenchmarkCorpus(b, source)
				expected = loaded.Generation
			} else {
				root = filepath.Join(b.TempDir(), "index")
			}
			options := SaveOptions{Limits: limits, ExpectedCurrentGeneration: &expected}
			if info.HasPipeline {
				options.Pipeline = &info.Pipeline
			}
			for b.Loop() {
				next, err := Save(b.Context(), root, loaded.Index, options)
				if err != nil {
					b.Fatal(err)
				}
				if name == "SaveReuse" {
					expected = next
					continue
				}
				b.StopTimer()
				if err := os.RemoveAll(root); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
}

func copyBenchmarkCorpus(b *testing.B, source string) string {
	b.Helper()
	root := b.TempDir()
	if err := os.CopyFS(root, os.DirFS(source)); err != nil {
		b.Fatal(err)
	}
	return root
}

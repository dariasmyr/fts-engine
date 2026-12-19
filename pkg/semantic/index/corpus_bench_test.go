package index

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
	limits := Limits{MaxFileBytes: 1 << 30, MaxLoadBytes: 8 << 30}
	b.Run("Open", func(b *testing.B) {
		for b.Loop() {
			if _, err := Open(b.Context(), source, OpenOptions{Limits: limits}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Inspect", func(b *testing.B) {
		for b.Loop() {
			if _, err := Inspect(b.Context(), source, limits); err != nil {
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
	b.Run("SaveReuse", func(b *testing.B) {
		store, save := benchmarkReuseWriter(b, copyBenchmarkCorpus(b, source))
		for b.Loop() {
			store.state.cache = nil // Preserve cold graph verification on every iteration.
			save()
		}
	})
	b.Run("SaveNew", func(b *testing.B) {
		loaded, err := Open(b.Context(), source, OpenOptions{Limits: limits})
		if err != nil {
			b.Fatal(err)
		}
		root := filepath.Join(b.TempDir(), "index")
		for b.Loop() {
			benchmarkSnapshotWrite(b, root, loaded.Index(), loaded.state.pipeline(), limits)
			b.StopTimer()
			if err := os.RemoveAll(root); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
		}
	})
}

func copyBenchmarkCorpus(b *testing.B, source string) string {
	b.Helper()
	root := b.TempDir()
	if err := os.CopyFS(root, os.DirFS(source)); err != nil {
		b.Fatal(err)
	}
	return root
}

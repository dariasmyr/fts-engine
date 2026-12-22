package index

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// BenchmarkPersistenceCorpus uses a prebuilt persistence root. Mutations run
// on private copies; corpus generation and setup are not timed.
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
	for _, mode := range []struct {
		name string
		repr vector.Representation
	}{{"Open", vector.Float32}, {"OpenInt8", vector.Int8}} {
		b.Run(mode.name, func(b *testing.B) {
			opts := OpenOptions{Limits: limits, Representation: mode.repr}
			var store Store
			var err error
			for b.Loop() {
				store, err = Open(b.Context(), source, opts)
				if err != nil {
					b.Fatal(err)
				}
			}
			runtime.GC()
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)
			runtime.KeepAlive(store)
			b.ReportMetric(float64(mem.HeapAlloc), "heap-live-B")
		})
	}
	// Each operation starts the timer after preparing its private copy.
	mutation := func(name string, run func(*testing.B, string) error) {
		b.Run(name, func(b *testing.B) {
			root := filepath.Join(b.TempDir(), "copy")
			for b.Loop() {
				b.StopTimer()
				if err := os.CopyFS(root, os.DirFS(source)); err != nil {
					b.Fatal(err)
				}
				err := run(b, root)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				if err := os.RemoveAll(root); err != nil {
					b.Fatal(err)
				}
				b.StartTimer()
			}
		})
	}
	open := func(b *testing.B, root string) Store {
		b.Helper()
		store, err := Open(b.Context(), root, OpenOptions{Limits: limits})
		if err != nil {
			b.Fatal(err)
		}
		return store
	}
	mutation("CommitDelete", func(b *testing.B, root string) error {
		idx := open(b, root).Index()
		stageCorpusDelete(b, idx)
		b.StartTimer()
		return idx.Commit(b.Context())
	})
	mutation("Compact", func(b *testing.B, root string) error {
		idx := open(b, root).Index()
		b.StartTimer()
		result, err := idx.Compact(b.Context(), CompactOptions{})
		if err == nil && !result.Changed {
			b.Skip("no compaction needed; use a multi-segment corpus")
		}
		return err
	})
	mutation("Prune", func(b *testing.B, root string) error {
		b.StartTimer()
		_, err := Prune(b.Context(), root, PruneOptions{Limits: limits, RetainGenerations: 1})
		return err
	})
	mutation("Rollback", func(b *testing.B, root string) error {
		store := open(b, root)
		base := store.Status().Generation
		stageCorpusDelete(b, store.Index())
		if err := store.Index().Commit(b.Context()); err != nil {
			return err
		}
		b.StartTimer()
		return RestoreGeneration(b.Context(), root, RestoreGenerationOptions{Limits: limits, Generation: base})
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
		loaded := open(b, source)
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

func stageCorpusDelete(b *testing.B, idx Index) {
	b.Helper()
	ids, err := idx.DocumentIDs(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	if len(ids) == 0 {
		b.Fatal("need a non-empty corpus")
	}
	if err := idx.DeleteDocument(b.Context(), ids[0]); err != nil {
		b.Fatal(err)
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

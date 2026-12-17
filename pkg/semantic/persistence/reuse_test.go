package persistence

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/dariasmyr/fts-engine/v2/pkg/document"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

func TestReuseCompactionWork(t *testing.T) {
	for _, warm := range []bool{false, true} {
		t.Run(fmt.Sprint(warm), func(t *testing.T) {
			ctx, root := t.Context(), t.TempDir()
			idx := newTestIndex(t)
			for i := range 10 {
				addTestDocumentSegment(t, ctx, idx, document.ID(fmt.Sprint(i)), []float32{float32(i), 2})
			}
			first := saveTestGenerations(t, ctx, root, idx, 1)[0]
			var cache *ReuseCache
			if warm {
				cache = new(ReuseCache)
			}
			loaded, err := Load(ctx, root, LoadOptions{Reuse: cache})
			if err != nil {
				t.Fatal(err)
			}
			opts := CompactAndSaveOptions{SaveOptions: SaveOptions{ExpectedCurrentGeneration: &first, Reuse: cache}, SegmentIDs: []index.SegmentID{1, 2}}
			cfg, err := saveSettings(opts.SaveOptions)
			if err != nil {
				t.Fatal(err)
			}
			counts := map[checkpoint]int{}
			cfg.checkpoints.beforeStep = func(c checkpoint) error { counts[c]++; return nil }
			next, err := compactWithCheckpoints(ctx, root, loaded.Index, opts.SegmentIDs, first, cfg)
			if err != nil {
				t.Fatal(err)
			}
			probes := 8
			if warm {
				probes = 0
			}
			if counts[checkpointIdentityProbe] != probes || counts[checkpointVerifyReusedSegment] != 8 || counts[checkpointWriteGraph] != 1 || counts[checkpointWriteVectors] != 1 {
				t.Fatalf("unexpected segment work: %v", counts)
			}
			if err := loaded.Index.DeleteDocument(ctx, "1"); err != nil {
				t.Fatal(err)
			}
			clear(counts)
			_, err = commitWithCheckpoints(ctx, root, loaded.Index, next, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if counts[checkpointVerifyReusedSegment] != 9 || counts[checkpointWriteVectors] != 0 || warm && counts[checkpointIdentityProbe] != 0 {
				t.Fatalf("liveness-only work: %v", counts)
			}
		})
	}
}

func TestReuseDoesNotTrustFilesOrMutableHandles(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	idx, gen := setupCompactionSave(t, root)
	cache := new(ReuseCache)
	opts := SaveOptions{Reuse: cache, ExpectedCurrentGeneration: &gen}
	next, err := Save(ctx, root, idx, opts)
	if err != nil {
		t.Fatal(err)
	}
	gen = next
	snap, err := idx.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	graph := snap.Segments[0].Index
	identity := graph.Identity()
	rows := graph.Vectors().(*vector.Float32Matrix)
	replacement, err := vector.NewFloat32Matrix(rows.Spec(), [][]float32{{-1, 0}})
	if err != nil {
		t.Fatal(err)
	}
	*rows = *replacement
	if graph.Identity() == identity {
		t.Fatal("row replacement preserved identity")
	}
	gen, err = Save(ctx, root, idx, opts)
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(ctx, root, LoadOptions{Reuse: cache})
	if err != nil {
		t.Fatal(err)
	}
	s, err := loaded.Index.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]float32, 2)
	if err := s.Segments[0].Index.Vectors().(*vector.Float32Matrix).ReadInto(ctx, 0, dst); err != nil || dst[0] != -1 || dst[1] != 0 {
		t.Fatalf("stale reuse: %v, %v", dst, err)
	}
	ref := cache.generation.Load().segments[s.Segments[0].ID].ref
	path := filepath.Join(newLayout(root).segment(ref.SegmentDirName), graphFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Save(ctx, root, loaded.Index, opts); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corruption: %v", err)
	}
}

func TestReuseCacheIsScopedToCurrentRootAndGeneration(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	idx, first := setupCompactionSave(t, root)
	var cache ReuseCache
	second, err := Save(ctx, root, idx, SaveOptions{Reuse: &cache, ExpectedCurrentGeneration: &first})
	if err != nil {
		t.Fatal(err)
	}
	copyRoot := t.TempDir()
	if err := os.CopyFS(copyRoot, os.DirFS(root)); err != nil {
		t.Fatal(err)
	}
	original := cache.generation.Load()
	save := func(path string, generation Generation) int {
		t.Helper()
		cfg, err := saveSettings(SaveOptions{Reuse: &cache, ExpectedCurrentGeneration: &generation})
		if err != nil {
			t.Fatal(err)
		}
		probes := 0
		cfg.checkpoints.beforeStep = func(c checkpoint) error {
			if c == checkpointIdentityProbe {
				probes++
			}
			return nil
		}
		if _, err := saveSnapshot(ctx, path, testSnapshot(t, ctx, idx), nil, generation, cfg); err != nil {
			t.Fatal(err)
		}
		return probes
	}
	if got := save(copyRoot, second); got != 3 {
		t.Fatalf("cross-root probes = %d", got)
	}
	cache.generation.Store(original) // keep the exact pre-recovery cache entry for the original root
	if err := SetCurrentGeneration(ctx, root, SetCurrentGenerationOptions{Generation: first}); err != nil {
		t.Fatal(err)
	}
	if got := save(root, first); got != 3 {
		t.Fatalf("post-recovery probes = %d", got)
	}
	if _, err := Save(ctx, root, idx, SaveOptions{Reuse: &cache, ExpectedCurrentGeneration: &second}); !errors.Is(err, ErrStaleGeneration) || cache.generation.Load() != nil {
		t.Fatalf("stale save = %v, cache remains %t", err, cache.generation.Load() != nil)
	}
}

func BenchmarkConfirmedSaveReuse(b *testing.B) {
	source := os.Getenv("FTS_PERSISTENCE_BENCH_ROOT")
	if source == "" {
		b.Skip("requires persisted corpus")
	}
	root := copyBenchmarkCorpus(b, source)
	ctx := b.Context()
	cache := new(ReuseCache)
	limits := Limits{MaxFileBytes: 1 << 30, MaxLoadBytes: 8 << 30}
	loaded, err := Load(ctx, root, LoadOptions{Reuse: cache, Limits: limits})
	if err != nil {
		b.Fatal(err)
	}
	info, err := ReadCurrentMetadata(ctx, root, limits)
	if err != nil {
		b.Fatal(err)
	}
	opts := SaveOptions{ExpectedCurrentGeneration: &loaded.Generation, Reuse: cache, Limits: limits}
	if info.HasPipeline {
		opts.Pipeline = &info.Pipeline
	}
	for b.Loop() {
		loaded.Generation, err = Save(ctx, root, loaded.Index, opts)
		if err != nil {
			b.Fatal(err)
		}
	}
}

// Measure retained process heap separately from timing. Each repetition loads
// a fresh corpus, performs four new generations, then drops the index while
// keeping only the caller's cache alive.
func BenchmarkReuseRetention(b *testing.B) {
	source := os.Getenv("FTS_PERSISTENCE_BENCH_ROOT")
	if source == "" {
		b.Skip("requires persisted corpus")
	}
	for range b.N {
		root := copyBenchmarkCorpus(b, source)
		ctx := b.Context()
		limits := Limits{MaxFileBytes: 1 << 30, MaxLoadBytes: 8 << 30}
		var m runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&m)
		base := m.HeapAlloc
		cache := new(ReuseCache)
		func() {
			loaded, err := Load(ctx, root, LoadOptions{Reuse: cache, Limits: limits})
			if err != nil {
				b.Fatal(err)
			}
			info, err := ReadCurrentMetadata(ctx, root, limits)
			if err != nil {
				b.Fatal(err)
			}
			opts := SaveOptions{Reuse: cache, ExpectedCurrentGeneration: &loaded.Generation, Limits: limits}
			if info.HasPipeline {
				opts.Pipeline = &info.Pipeline
			}
			for range 4 {
				loaded.Generation, err = Save(ctx, root, loaded.Index, opts)
				if err != nil {
					b.Fatal(err)
				}
			}
		}()
		runtime.GC()
		runtime.ReadMemStats(&m)
		b.ReportMetric(float64(m.HeapAlloc)-float64(base), "retained-process-delta-B")
		runtime.KeepAlive(cache)
	}
}

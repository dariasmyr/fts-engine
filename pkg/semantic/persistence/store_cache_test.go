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
			saveTestGenerations(t, ctx, root, idx, 1)
			store := openTestRoot(t, root)
			if !warm {
				store.cache = nil
			}
			counts := map[checkpoint]int{}
			store.cfg.checkpoints.beforeStep = func(c checkpoint) error { counts[c]++; return nil }
			_, err := store.Index().Compact(ctx, index.CompactOptions{SegmentIDs: []index.SegmentID{1, 2}})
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
			if err := store.Index().DeleteDocument(ctx, "1"); err != nil {
				t.Fatal(err)
			}
			clear(counts)
			err = store.Index().Commit(ctx)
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
	setupCompactionSave(t, root)
	store := openTestRoot(t, root)
	idx := store.Index()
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
	if err := stageTestDocument(ctx, idx, "new", []float32{2, 1}); err != nil {
		t.Fatal(err)
	}
	if err = idx.Commit(ctx); !errors.Is(err, ErrStaleGeneration) {
		t.Fatalf("mutated matrix: %v", err)
	}
	loaded := openTestRoot(t, root)
	s, err := loaded.Index().Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dst := make([]float32, 2)
	if err := s.Segments[0].Index.Vectors().(*vector.Float32Matrix).ReadInto(ctx, 0, dst); err != nil || dst[0] <= 0 || dst[1] <= 0 {
		t.Fatalf("stale reuse: %v, %v", dst, err)
	}
	ref := loaded.cache.segments[s.Segments[0].ID].ref
	path := filepath.Join(newLayout(root).segment(ref.SegmentDirName), graphFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := stageTestDocument(ctx, loaded.Index(), "new", []float32{2, 1}); err != nil {
		t.Fatal(err)
	}
	if err := loaded.Index().Commit(ctx); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corruption: %v", err)
	}
}

func TestStoreCacheIsScopedToCurrentRootAndGeneration(t *testing.T) {
	ctx, parent := t.Context(), t.TempDir()
	root := filepath.Join(parent, "index")
	_, first := setupCompactionSave(t, root)
	store := openTestRoot(t, root)
	save := func(store *Store, id document.ID) int {
		t.Helper()
		probes := 0
		store.cfg.checkpoints.beforeStep = func(c checkpoint) error {
			if c == checkpointIdentityProbe {
				probes++
			}
			return nil
		}
		storeAdd(t, store, id)
		return probes
	}
	// A byte-identical copy at the same path has a different filesystem identity.
	old := filepath.Join(parent, "old")
	if err := os.Rename(root, old); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(root, os.DirFS(old)); err != nil {
		t.Fatal(err)
	}
	if got := save(store, "fourth"); got != 3 {
		t.Fatalf("cross-root probes = %d", got)
	}
	if err := RestoreGeneration(ctx, root, RestoreGenerationOptions{Generation: first}); err != nil {
		t.Fatal(err)
	}
	recovered := openTestRoot(t, root)
	recovered.cache = store.cache // Simulate an entry from the same directory before rollback.
	if got := save(recovered, "other"); got != 3 {
		t.Fatalf("post-recovery probes = %d", got)
	}
	if err := stageTestDocument(ctx, store.Index(), "stale", []float32{1, 2}); err != nil {
		t.Fatal(err)
	}
	if err := store.Index().Commit(ctx); !errors.Is(err, ErrStaleGeneration) || store.cache != nil {
		t.Fatalf("stale save = %v, cache remains %t", err, store.cache != nil)
	}
}

// Exercise the writer directly: Commit intentionally skips unchanged snapshots.
func benchmarkReuseWriter(b *testing.B, root string) (*Store, func()) {
	b.Helper()
	ctx := b.Context()
	store, err := Open(ctx, root, OpenOptions{Limits: Limits{MaxFileBytes: 1 << 30, MaxLoadBytes: 8 << 30}})
	if err != nil {
		b.Fatal(err)
	}
	return store, func() {
		snapshot, err := store.Index().Snapshot(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if err := (indexPersistence{store}).Save(ctx, snapshot.Revision, snapshot); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConfirmedSaveReuse(b *testing.B) {
	source := os.Getenv("FTS_PERSISTENCE_BENCH_ROOT")
	if source == "" {
		b.Skip("requires persisted corpus")
	}
	root := copyBenchmarkCorpus(b, source)
	_, save := benchmarkReuseWriter(b, root)
	for b.Loop() {
		save()
	}
}

// Measure retained process heap separately from timing. Each repetition loads
// a fresh corpus, performs four new generations, then drops the index while
// keeping only the Store's cache alive.
func BenchmarkReuseRetention(b *testing.B) {
	source := os.Getenv("FTS_PERSISTENCE_BENCH_ROOT")
	if source == "" {
		b.Skip("requires persisted corpus")
	}
	for range b.N {
		root := copyBenchmarkCorpus(b, source)
		var m runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&m)
		base := m.HeapAlloc
		cache := func() *segmentCache {
			store, save := benchmarkReuseWriter(b, root)
			for range 4 {
				save()
			}
			return store.cache
		}()
		runtime.GC()
		runtime.ReadMemStats(&m)
		b.ReportMetric(float64(m.HeapAlloc)-float64(base), "retained-process-delta-B")
		runtime.KeepAlive(cache)
	}
}

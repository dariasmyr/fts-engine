package semanticbench

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"time"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
)

type CompactReport struct {
	Before, After                     index.Statistics
	Result                            index.CompactionResult
	Generation                        uint64
	Duration, Verify, Prune, Total    time.Duration
	Pruned                            index.PruneResult
	BytesBefore, BytesAfter           int64
	Allocated, Mallocs, Frees         uint64
	HeapBefore, HeapAfter, PostGCHeap uint64
	GCCycles                          uint32
	GCPause                           time.Duration
}

func directorySize(root string) (int64, error) {
	var size int64
	err := filepath.WalkDir(root, func(_ string, entry os.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		size += info.Size()
		return nil
	})
	return size, err
}

func measureMaintenance(ctx context.Context, svc *service.Service, opts LiveOptions, r *CompactReport) error {
	start := time.Now()
	r.Before = svc.Statistics().Statistics
	p := opts.Config.Persistence
	if p != nil {
		size, err := directorySize(p.Path)
		if err != nil {
			return err
		}
		r.BytesBefore = size
	}
	stop := startSemanticCompactionHeartbeat(slog.Default())
	err := measureSemanticCompaction(opts.ProfilePath, r, func() error {
		var err error
		r.Result, err = svc.Compact(ctx, index.CompactOptions{Policy: opts.Policy})
		return err
	})
	stop()
	if err != nil {
		return err
	}
	stats := svc.Statistics()
	r.After = stats.Statistics
	if r.After.Documents != r.Before.Documents || r.After.LiveVectors != r.Before.LiveVectors {
		return errors.New("compaction changed live document or vector counts")
	}
	if p != nil {
		r.Generation = stats.Storage.Generation.ID
		verify := time.Now()
		store, err := index.Open(ctx, p.Path, index.OpenOptions{Limits: p.Limits, Representation: opts.Config.Index.Representation})
		r.Verify = time.Since(verify)
		if err != nil {
			return err
		}
		if store.Status().Generation != stats.Storage.Generation || store.Index().Statistics() != r.After {
			return errors.New("compaction verification failed")
		}
		if opts.Retain > 0 {
			prune := time.Now()
			r.Pruned, err = index.Prune(ctx, p.Path, index.PruneOptions{Limits: p.Limits, RetainGenerations: opts.Retain})
			r.Prune = time.Since(prune)
			if err != nil {
				return err
			}
		}
		r.BytesAfter, err = directorySize(p.Path)
		if err != nil {
			return err
		}
	}
	r.Total = time.Since(start)
	return nil
}

func startSemanticCompactionHeartbeat(log *slog.Logger) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	startedAt := time.Now()
	go func() {
		defer close(done)
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				log.Info("Semantic compaction in progress", "elapsed", time.Since(startedAt))
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}

func measureSemanticCompaction(profilePath string, r *CompactReport, compact func() error) error {
	var stopCPUProfile func() error
	if profilePath != "" {
		if err := os.Mkdir(profilePath, 0o755); err != nil {
			return fmt.Errorf("create new compaction profile directory: %w", err)
		}
		runtime.GC()
		stop, err := startCPUProfile(profilePath)
		if err != nil {
			return err
		}
		stopCPUProfile = stop
	}
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	startedAt := time.Now()
	compactErr := compact()
	r.Duration = time.Since(startedAt)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	r.Allocated = after.TotalAlloc - before.TotalAlloc
	r.Mallocs = after.Mallocs - before.Mallocs
	r.Frees = after.Frees - before.Frees
	r.HeapBefore = before.HeapAlloc
	r.HeapAfter = after.HeapAlloc
	r.GCCycles = after.NumGC - before.NumGC
	r.GCPause = time.Duration(after.PauseTotalNs - before.PauseTotalNs)
	if stopCPUProfile == nil {
		return compactErr
	}
	stopProfileErr := stopCPUProfile()

	runtime.GC()
	var postGC runtime.MemStats
	runtime.ReadMemStats(&postGC)
	r.PostGCHeap = postGC.HeapAlloc
	return errors.Join(compactErr, stopProfileErr, writeMemoryProfiles(profilePath))
}

func startCPUProfile(profilePath string) (func() error, error) {
	file, err := os.Create(filepath.Join(profilePath, "cpu.pprof"))
	if err != nil {
		return nil, fmt.Errorf("create compaction CPU profile: %w", err)
	}
	if err := pprof.StartCPUProfile(file); err != nil {
		return nil, fmt.Errorf("start compaction CPU profile: %w", errors.Join(err, file.Close()))
	}
	return func() error {
		pprof.StopCPUProfile()
		if err := file.Close(); err != nil {
			return fmt.Errorf("close compaction CPU profile: %w", err)
		}
		return nil
	}, nil
}

func writeMemoryProfiles(profilePath string) error {
	if err := writeProfile(filepath.Join(profilePath, "allocs.pprof"), pprof.Lookup("allocs")); err != nil {
		return err
	}
	return writeProfile(filepath.Join(profilePath, "heap.pprof"), pprof.Lookup("heap"))
}

func writeProfile(path string, profile *pprof.Profile) error {
	if profile == nil {
		return fmt.Errorf("runtime profile for %q is unavailable", filepath.Base(path))
	}
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create runtime profile %q: %w", path, err)
	}
	writeErr := profile.WriteTo(file, 0)
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return fmt.Errorf("write runtime profile %q: %w", path, err)
	}
	return nil
}

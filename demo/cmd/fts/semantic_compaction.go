package main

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
	semanticpersist "github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence"
)

type semanticCompactionMetrics struct {
	duration    time.Duration
	allocated   uint64
	mallocs     uint64
	frees       uint64
	heapBefore  uint64
	heapAfter   uint64
	postGCHeap  uint64
	gcCycles    uint32
	gcPause     time.Duration
	statsBefore index.Statistics
	statsAfter  index.Statistics
}

type semanticCompactionReport struct {
	skipped        bool
	compact        semanticCompactionMetrics
	verifyDuration time.Duration
	pruneDuration  time.Duration
	totalDuration  time.Duration
	bytesBefore    int64
	bytesAfter     int64
	generation     semanticpersist.Generation
	pruneResult    semanticpersist.PruneResult
}

func runSemanticCompaction(
	ctx context.Context,
	log *slog.Logger,
	runtimeState *semanticRuntime,
) (semanticCompactionReport, error) {
	if runtimeState == nil || !runtimeState.compaction.Enabled {
		return semanticCompactionReport{}, nil
	}
	if runtimeState.service == nil {
		return semanticCompactionReport{}, errors.New("semantic compaction requires an initialized index")
	}

	startedAt := time.Now()
	stats := runtimeState.service.Statistics()
	report := semanticCompactionReport{generation: runtimeState.generation}
	c := runtimeState.compaction
	var policy *index.CompactionPolicy
	if c.Mode == "policy" {
		policy = &index.CompactionPolicy{MergeSegmentThreshold: c.MergeSegmentThreshold, StaleRowThreshold: c.StaleRowThreshold, MaxRebuildRows: c.MaxRebuildRows}
		start := time.Now()
		preview, err := runtimeState.service.SelectCompaction(ctx, *policy)
		if err != nil {
			return report, err
		}
		log.Info("Semantic policy preview", "preview_duration", time.Since(start), "segment_ids", preview.SegmentIDs, "live_rows", preview.LiveRows, "stale_rows", preview.StaleRows, "physical_rows", preview.LiveRows+preview.StaleRows)
	}
	if c.ProfilePath != "" {
		var err error
		report.bytesBefore, err = semanticPersistenceSize(runtimeState.persistencePath)
		if err != nil {
			return report, fmt.Errorf("measure semantic persistence before compaction: %w", err)
		}
	}
	if policy == nil && semanticIndexIsCompacted(stats) {
		report.skipped = true
		report.compact.statsBefore, report.compact.statsAfter = stats, stats
		log.Info("Skipping semantic compaction: index is already compacted",
			"segments", stats.Segments,
			"live_vectors", stats.LiveVectors,
			"stale_vectors", stats.StaleVectors,
			"generation", runtimeState.generation.ID,
		)
	} else {

		config, _ := runtimeState.service.Config()
		log.Info("Starting semantic compaction",
			"segments", stats.Segments,
			"live_vectors", stats.LiveVectors,
			"physical_vectors", stats.PhysicalVectors,
			"dimensions", config.Index.Dimensions,
		)
		stopHeartbeat := startSemanticCompactionHeartbeat(log)
		metrics, err := measureSemanticCompaction(
			ctx,
			func(ctx context.Context) error {
				generation, err := semanticpersist.CompactAndSaveService(ctx, runtimeState.persistencePath, runtimeState.service, semanticpersist.CompactAndSaveOptions{
					Policy: policy,
					SaveOptions: semanticpersist.SaveOptions{
						Reuse: &runtimeState.reuse, ExpectedCurrentGeneration: &runtimeState.generation,
						Limits: runtimeState.persistenceLimits,
					},
				})
				if err == nil {
					if generation.ID == 0 {
						report.skipped = true
					} else {
						runtimeState.generation = generation
						report.generation = generation
					}
				}
				return err
			},
			runtimeState.service.Statistics,
			runtimeState.compaction.ProfilePath,
		)
		stopHeartbeat()
		report.compact = metrics
		if err != nil {
			return report, fmt.Errorf("compact and save semantic index: %w", runtimeState.resolveSaveError(ctx, err))
		}
		if report.skipped {
			log.Info("Skipping semantic maintenance: no range met the active thresholds and rebuild cap", "last_known_generation", report.generation.ID)
		}
	}

	if runtimeState.compaction.Prune {
		if err := verifyAndPruneSemanticGenerations(ctx, runtimeState, report.compact.statsAfter, &report); err != nil {
			return report, err
		}
	}

	if c.ProfilePath != "" {
		var err error
		report.bytesAfter, err = semanticPersistenceSize(runtimeState.persistencePath)
		if err != nil {
			return report, fmt.Errorf("measure semantic persistence after compaction: %w", err)
		}
	}
	report.totalDuration = time.Since(startedAt)
	logSemanticCompactionReport(log, runtimeState, report)
	return report, nil
}

func verifyAndPruneSemanticGenerations(
	ctx context.Context,
	runtimeState *semanticRuntime,
	wantStats index.Statistics,
	report *semanticCompactionReport,
) error {
	verifyStartedAt := time.Now()
	verifyErr := verifySemanticGeneration(
		ctx,
		runtimeState.persistencePath,
		runtimeState.generation,
		wantStats,
		semanticpersist.LoadOptions{Limits: runtimeState.persistenceLimits, Representation: runtimeState.representation},
	)
	report.verifyDuration = time.Since(verifyStartedAt)
	if verifyErr != nil {
		return fmt.Errorf("verify compacted semantic generation before prune: %w", verifyErr)
	}

	pruneStartedAt := time.Now()
	pruneResult, pruneErr := semanticpersist.Prune(
		ctx,
		runtimeState.persistencePath,
		semanticpersist.PruneOptions{
			RetainGenerations: max(1, runtimeState.compaction.RetainGenerations),
			Limits:            runtimeState.persistenceLimits,
		},
	)
	report.pruneDuration = time.Since(pruneStartedAt)
	report.pruneResult = pruneResult
	if pruneErr != nil {
		return fmt.Errorf("prune compacted semantic index: %w", pruneErr)
	}
	return nil
}

func verifySemanticGeneration(
	ctx context.Context,
	path string,
	wantGeneration semanticpersist.Generation,
	wantStats index.Statistics,
	options semanticpersist.LoadOptions,
) error {
	loaded, err := semanticpersist.Load(ctx, path, options)
	if err != nil {
		return err
	}
	if loaded.Generation.ID != wantGeneration.ID {
		return fmt.Errorf("loaded generation %d, want %d", loaded.Generation.ID, wantGeneration.ID)
	}
	if stats := loaded.Index.Statistics(); stats != wantStats {
		return fmt.Errorf("loaded statistics %+v, want %+v", stats, wantStats)
	}
	return nil
}

func semanticIndexIsCompacted(stats index.Statistics) bool {
	return stats.Segments <= 1 && stats.StaleVectors == 0
}

func semanticPersistenceSize(path string) (int64, error) {
	if path == "" {
		return 0, nil
	}
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	return directorySize(path)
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

func measureSemanticCompaction(
	ctx context.Context,
	compact func(context.Context) error,
	statistics func() index.Statistics,
	profilePath string,
) (semanticCompactionMetrics, error) {
	metrics := semanticCompactionMetrics{statsBefore: statistics()}
	if profilePath == "" {
		start := time.Now()
		err := compact(ctx)
		metrics.duration = time.Since(start)
		metrics.statsAfter = statistics()
		return metrics, err
	}
	if err := os.MkdirAll(profilePath, 0o755); err != nil {
		return metrics, fmt.Errorf("create compaction profile directory: %w", err)
	}

	runtime.GC()
	stopCPUProfile, err := startCPUProfile(profilePath)
	if err != nil {
		return metrics, err
	}
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	startedAt := time.Now()
	compactErr := compact(ctx)
	metrics.duration = time.Since(startedAt)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	stopProfileErr := stopCPUProfile()

	metrics.statsAfter = statistics()
	metrics.allocated = after.TotalAlloc - before.TotalAlloc
	metrics.mallocs = after.Mallocs - before.Mallocs
	metrics.frees = after.Frees - before.Frees
	metrics.heapBefore = before.HeapAlloc
	metrics.heapAfter = after.HeapAlloc
	metrics.gcCycles = after.NumGC - before.NumGC
	metrics.gcPause = time.Duration(after.PauseTotalNs - before.PauseTotalNs)

	runtime.GC()
	var postGC runtime.MemStats
	runtime.ReadMemStats(&postGC)
	metrics.postGCHeap = postGC.HeapAlloc
	if err := writeMemoryProfiles(profilePath); err != nil {
		return metrics, errors.Join(compactErr, stopProfileErr, err)
	}
	return metrics, errors.Join(compactErr, stopProfileErr)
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

func logSemanticCompactionReport(
	log *slog.Logger,
	runtimeState *semanticRuntime,
	report semanticCompactionReport,
) {
	metrics := report.compact
	if runtimeState.compaction.ProfilePath != "" {
		log = log.With("profile_path", runtimeState.compaction.ProfilePath, "persisted_bytes_before", report.bytesBefore, "persisted_bytes_after", report.bytesAfter)
		if metrics.duration != 0 {
			log = log.With("allocated_bytes", metrics.allocated, "mallocs", metrics.mallocs, "frees", metrics.frees, "heap_before_bytes", metrics.heapBefore, "heap_after_bytes", metrics.heapAfter, "post_gc_heap_bytes", metrics.postGCHeap, "gc_cycles", metrics.gcCycles, "gc_pause", metrics.gcPause)
		}
	}
	log.Info("Semantic compaction summary",
		"path", runtimeState.persistencePath,
		"durable_compact_and_save_duration", metrics.duration,
		"mode", runtimeState.compaction.Mode, "skipped", report.skipped,
		"verify_duration", report.verifyDuration,
		"prune_duration", report.pruneDuration,
		"total_duration", report.totalDuration,
		"segments_before", metrics.statsBefore.Segments,
		"segments_after", metrics.statsAfter.Segments,
		"physical_vectors_before", metrics.statsBefore.PhysicalVectors,
		"physical_vectors_after", metrics.statsAfter.PhysicalVectors,
		"live_vectors", metrics.statsAfter.LiveVectors,
		"stale_vectors_before", metrics.statsBefore.StaleVectors,
		"stale_vectors_after", metrics.statsAfter.StaleVectors,
		"generation", report.generation.ID,
		"removed_generations", report.pruneResult.RemovedGenerations,
		"removed_segment_objects", report.pruneResult.RemovedSegmentObjects,
	)
}

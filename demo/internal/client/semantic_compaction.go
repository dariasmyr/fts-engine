package client

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
)

type semanticCompactionReport struct {
	skipped     bool
	generation  index.Generation
	pruneResult index.PruneResult
}

func runSemanticCompaction(ctx context.Context, log *slog.Logger, state *semanticRuntime) (semanticCompactionReport, error) {
	var report semanticCompactionReport
	if state == nil || !state.compaction.Enabled {
		return report, nil
	}
	if state.service == nil || state.readOnly {
		return report, errors.New("semantic compaction requires a writable service")
	}
	stats := state.service.Statistics()
	if stats.Storage == nil {
		return report, errors.New("semantic compaction requires a persistent service")
	}
	c := state.compaction
	var policy *index.CompactionPolicy
	if c.Mode == "policy" {
		policy = &index.CompactionPolicy{
			MergeSegmentThreshold: c.MergeSegmentThreshold,
			StaleRowThreshold:     c.StaleRowThreshold,
			MaxRebuildRows:        c.MaxRebuildRows,
		}
	}
	report.skipped = policy == nil && semanticIndexIsCompacted(stats.Statistics)
	if !report.skipped {
		result, err := state.service.Compact(ctx, index.CompactOptions{Policy: policy})
		if err != nil {
			return report, fmt.Errorf("compact semantic index: %w", state.resolveSaveError(ctx, err))
		}
		report.skipped = !result.Changed
		stats = state.service.Statistics()
		if policy != nil {
			log.Info("Semantic policy selection", "segment_ids", result.Selection.SegmentIDs,
				"live_rows", result.Selection.LiveRows, "stale_rows", result.Selection.StaleRows)
		}
	}
	report.generation = stats.Storage.Generation
	log.Info("Semantic maintenance", "generation", report.generation.ID, "skipped", report.skipped)
	if !c.Prune {
		return report, nil
	}
	// A skipped pass does not check CURRENT. Verify it before pruning in either case.
	open := state.openOptions
	options := index.OpenOptions{Limits: open.Limits, Representation: open.Representation}
	if err := verifySemanticGeneration(ctx, open.Path, report.generation, stats.Statistics, options); err != nil {
		return report, fmt.Errorf("verify compacted semantic generation before prune: %w", err)
	}
	result, err := index.Prune(ctx, open.Path, index.PruneOptions{
		RetainGenerations: max(1, c.RetainGenerations),
		Limits:            open.Limits,
	})
	report.pruneResult = result
	if err != nil {
		return report, fmt.Errorf("prune compacted semantic index: %w", err)
	}
	return report, nil
}

func verifySemanticGeneration(
	ctx context.Context,
	path string,
	wantGeneration index.Generation,
	wantStats index.Statistics,
	options index.OpenOptions,
) error {
	loaded, err := index.Open(ctx, path, options)
	if err != nil {
		return err
	}
	if loaded.Status().Generation != wantGeneration {
		return fmt.Errorf("loaded generation %d, want %d", loaded.Status().Generation.ID, wantGeneration.ID)
	}
	if stats := loaded.Index().Statistics(); stats != wantStats {
		return fmt.Errorf("loaded statistics %+v, want %+v", stats, wantStats)
	}
	return nil
}

func semanticIndexIsCompacted(stats index.Statistics) bool {
	return stats.Segments <= 1 && stats.StaleVectors == 0
}

package persistence

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

// CompactAndSaveOptions configures one compaction and save.
type CompactAndSaveOptions struct {
	SaveOptions
	// SegmentIDs follows [index.CompactOptions.SegmentIDs]: nil selects all
	// segments, a non-nil empty slice selects none.
	SegmentIDs []index.SegmentID
	// Policy selects instead of SegmentIDs. If nothing is selected, no disk
	// generation is verified or written; the result is Generation{}, nil.
	Policy *index.CompactionPolicy
}

// CompactAndSave compacts the selected segments and saves the resulting
// generation before making it searchable. It rejects pending mutations and
// requires [SaveOptions.ExpectedCurrentGeneration] to match CURRENT.
// A manual no-op still saves a new generation. A policy no-op skips storage.
//
// On failure before CURRENT replacement, the old view remains searchable.
// On ErrIndeterminate, the candidate becomes searchable and the caller must
// consult Load to determine the active disk generation.
func CompactAndSave(
	ctx context.Context, dst string, idx *index.Index, options CompactAndSaveOptions,
) (Generation, error) {
	cfg, err := saveSettings(options.SaveOptions)
	if err != nil {
		return Generation{}, err
	}
	if idx == nil {
		return Generation{}, ErrCorrupt
	}
	if options.Pipeline != nil {
		pipeline := *options.Pipeline
		options.Pipeline = &pipeline
	}
	if dst == "" {
		return Generation{}, ErrCorrupt
	}
	expected := *options.ExpectedCurrentGeneration
	var saved saveResult
	_, err = idx.Compact(ctx, index.CompactOptions{
		SegmentIDs: options.SegmentIDs, Policy: options.Policy,
		BeforePublish: saved.beforePublish(ctx, dst, options.Pipeline, expected, &cfg, readCompactionBase),
	})
	return saved.result(err)
}

// CompactAndSaveService has CompactAndSave's publication and no-op semantics.
// The stored pipeline comes from svc; a caller-supplied pipeline is rejected.
func CompactAndSaveService(ctx context.Context, dst string, svc *service.Service, options CompactAndSaveOptions) (Generation, error) {
	cfg, pipeline, err := serviceSaveSettings(svc, options.SaveOptions)
	if err != nil {
		return Generation{}, err
	}
	if dst == "" {
		return Generation{}, ErrCorrupt
	}
	expected := *options.ExpectedCurrentGeneration
	var saved saveResult
	_, err = svc.Compact(ctx, index.CompactOptions{
		SegmentIDs: options.SegmentIDs, Policy: options.Policy,
		BeforePublish: saved.beforePublish(ctx, dst, &pipeline, expected, &cfg, readCompactionBase),
	})
	return saved.result(err)
}

// Int8 compaction reads exact vectors from CURRENT. Its logical revision must
// match the one being compacted; Float32 compaction writes from memory.
func readCompactionBase(ctx context.Context, d *lockedDirectory, expected Generation, revision index.Revision, pipeline *service.PipelineConfig) (storedGeneration, error) {
	current, err := readSaveBase(ctx, d, expected, revision, pipeline)
	if err != nil {
		return storedGeneration{}, err
	}
	if revision.Config.Representation == vector.Int8 &&
		(current.manifest.GenerationID == 0 || current.metadata.IndexVersion != revision.IndexVersion ||
			current.metadata.MaxAllocatedVectorID != revision.MaxAllocatedVectorID) {
		return storedGeneration{}, ErrStaleGeneration
	}
	return current, nil
}

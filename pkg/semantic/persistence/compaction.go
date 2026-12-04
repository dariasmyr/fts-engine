package persistence

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/service"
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
	change, err := idx.PrepareCompaction(ctx, index.CompactOptions{SegmentIDs: options.SegmentIDs, Policy: options.Policy})
	if err != nil || change == nil {
		return Generation{}, err
	}
	defer change.Close()
	return saveAndPublish(ctx, dst, *change, options.Pipeline, expected, cfg)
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
	change, err := svc.PrepareCompaction(ctx, index.CompactOptions{SegmentIDs: options.SegmentIDs, Policy: options.Policy})
	if err != nil || change == nil {
		return Generation{}, err
	}
	defer change.Close()
	return saveAndPublish(ctx, dst, *change, &pipeline, expected, cfg)
}

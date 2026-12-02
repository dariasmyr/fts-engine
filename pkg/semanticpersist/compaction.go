package semanticpersist

import (
	"context"

	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage"
)

// CompactAndSaveOptions configures one compaction and save.
type CompactAndSaveOptions struct {
	SaveOptions
	// SegmentIDs follows [index.CompactOptions.SegmentIDs]: nil selects all
	// segments, a non-nil empty slice selects none.
	SegmentIDs []index.SegmentID
}

// CompactAndSave compacts the selected segments and saves the resulting
// generation before making it searchable. It rejects pending mutations and
// requires [SaveOptions.ExpectedCurrentGeneration] to match CURRENT.
// Even when the selection requires no compaction, it saves a new generation.
//
// On failure before CURRENT replacement, the old view remains searchable.
// On ErrIndeterminate, the candidate becomes searchable and the caller must
// consult Load to determine the active disk generation.
func CompactAndSave(
	ctx context.Context, dir string, idx *index.Index, options CompactAndSaveOptions,
) (Generation, error) {
	cfg, err := saveSettings(options.SaveOptions)
	if err != nil {
		return Generation{}, err
	}
	if idx == nil {
		return Generation{}, ErrCorrupt
	}
	return compactAndSave(ctx, dir, idx, options, cfg)
}

func compactAndSave(
	ctx context.Context, dir string, idx *index.Index, options CompactAndSaveOptions, cfg storage.Settings,
) (Generation, error) {
	if options.Pipeline != nil {
		pipeline := *options.Pipeline
		options.Pipeline = &pipeline
	}
	return commitAndSave(ctx, dir, func(ctx context.Context, beforePublish ...index.BeforePublish) error {
		return idx.Compact(ctx, index.CompactOptions{SegmentIDs: options.SegmentIDs, BeforePublish: beforePublish[0]})
	}, options.Pipeline, *options.ExpectedCurrentGeneration, cfg)
}

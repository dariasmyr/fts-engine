package storage

import (
	"context"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

type segmentVerification bool

const (
	verifyOnly    segmentVerification = false
	verifyAndSync segmentVerification = true
)

func (o *Operation) VerifyAndSyncSegmentFiles(ctx context.Context, ref generationformat.SegmentRef) error {
	return o.verifySegmentFiles(ctx, ref, verifyAndSync)
}

func (o *Operation) verifySegmentFiles(ctx context.Context, ref generationformat.SegmentRef, mode segmentVerification) error {
	path, err := o.existingObjectPath(ref)
	if err != nil {
		return err
	}
	limits := o.settings.Limits
	if err := verifyReferencedFile(
		ctx,
		filepath.Join(path, VectorsFileName),
		ref.Vectors,
		limits.maxVectorFileBytes(),
		mode,
	); err != nil {
		return err
	}
	if err := verifyReferencedFile(
		ctx,
		filepath.Join(path, GraphFileName),
		ref.Graph,
		limits.maxGraphFileBytes(),
		mode,
	); err != nil {
		return err
	}
	if mode == verifyAndSync {
		return persistfs.SyncDirectory(path)
	}
	return nil
}

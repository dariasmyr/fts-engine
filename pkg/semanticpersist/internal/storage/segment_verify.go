package storage

import (
	"context"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
)

func (o *Operation) VerifyAndSyncSegmentFiles(ctx context.Context, ref generationformat.SegmentRef) error {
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
	); err != nil {
		return err
	}
	if err := verifyReferencedFile(
		ctx,
		filepath.Join(path, GraphFileName),
		ref.Graph,
		limits.maxGraphFileBytes(),
	); err != nil {
		return err
	}
	return persistfs.SyncDirectory(path)
}

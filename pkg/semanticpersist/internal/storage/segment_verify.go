package storage

import (
	"context"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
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
		min(limits.MaxFileBytes, limits.MaxVectorBytes+matrix.FileOverhead),
	); err != nil {
		return err
	}
	if err := verifyReferencedFile(
		ctx,
		filepath.Join(path, GraphFileName),
		ref.Graph,
		min(limits.MaxFileBytes, limits.MaxGraphBytes),
	); err != nil {
		return err
	}
	return persistfs.SyncDirectory(path)
}

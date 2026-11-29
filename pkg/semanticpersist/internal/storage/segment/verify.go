package segment

import (
	"context"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func (s Store) Verify(ctx context.Context, ref generationformat.SegmentRef) error {
	if !ValidObjectID(ref.ObjectID) || ref.ObjectID != ObjectID(ref.Vectors, ref.Graph) {
		return files.ErrCorrupt
	}
	path := s.layout.Segment(ref.ObjectID)
	if err := s.layout.EnsureContained(path); err != nil {
		return err
	}
	if err := files.ValidateDirectory(path); err != nil {
		return files.CorruptMissingReference(err)
	}
	if err := files.VerifyReferencedFile(ctx, filepath.Join(path, files.VectorsFileName), ref.Vectors, min(s.limits.MaxFileBytes, s.limits.MaxVectorBytes+matrix.MatrixFileOverhead)); err != nil {
		return err
	}
	if err := files.VerifyReferencedFile(ctx, filepath.Join(path, files.GraphFileName), ref.Graph, min(s.limits.MaxFileBytes, s.limits.MaxGraphBytes)); err != nil {
		return err
	}
	return persistfs.SyncDirectory(path)
}

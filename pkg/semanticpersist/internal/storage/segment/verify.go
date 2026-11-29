package segment

import (
	"context"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

// MatchesFiles checks in-memory identities only. Verify must still check disk.
func MatchesFiles(index *hnsw.Index, ref generationformat.SegmentRef) bool {
	return index.Matrix().MatchesMatrixFile(ref.Vectors.Size, ref.Vectors.SHA256) &&
		index.MatchesGraphFile(hnsw.GraphBinding(ref.Vectors), hnsw.GraphBinding(ref.Graph))
}

func (s Store) Verify(ctx context.Context, ref generationformat.SegmentRef) error {
	path, err := s.existingObjectPath(ref)
	if err != nil {
		return err
	}
	limits := s.Settings.Limits
	if err := storagefiles.VerifyReferencedFile(
		ctx,
		filepath.Join(path, storagefiles.VectorsFileName),
		ref.Vectors,
		min(limits.MaxFileBytes, limits.MaxVectorBytes+matrix.FileOverhead),
	); err != nil {
		return err
	}
	if err := storagefiles.VerifyReferencedFile(
		ctx,
		filepath.Join(path, storagefiles.GraphFileName),
		ref.Graph,
		min(limits.MaxFileBytes, limits.MaxGraphBytes),
	); err != nil {
		return err
	}
	return persistfs.SyncDirectory(path)
}

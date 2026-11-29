package segment

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func (s Store) Put(ctx context.Context, index *hnsw.Index) (generationformat.SegmentRef, error) {
	segmentTemp, err := os.MkdirTemp(s.layout.Segments, ".tmp-seg-")
	if err != nil {
		return generationformat.SegmentRef{}, fmt.Errorf("semanticpersist: create segment temp: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(segmentTemp)
		}
	}()

	if err := s.checkpoints.Before(ctx, files.CheckpointWriteVectors); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if index == nil || index.Matrix() == nil {
		return generationformat.SegmentRef{}, files.ErrCorrupt
	}
	vectorsRef, err := s.writeVectors(ctx, filepath.Join(segmentTemp, files.VectorsFileName), index.Matrix())
	if err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := s.checkpoints.After(files.CheckpointWriteVectors); err != nil {
		return generationformat.SegmentRef{}, err
	}

	if err := s.checkpoints.Before(ctx, files.CheckpointWriteGraph); err != nil {
		return generationformat.SegmentRef{}, err
	}
	graphRef, err := s.writeGraph(ctx, filepath.Join(segmentTemp, files.GraphFileName), index, vectorsRef)
	if err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := s.checkpoints.After(files.CheckpointWriteGraph); err != nil {
		return generationformat.SegmentRef{}, err
	}

	if err := s.checkpoints.Before(ctx, files.CheckpointSyncSegment); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := persistfs.SyncDirectory(segmentTemp); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := s.checkpoints.After(files.CheckpointSyncSegment); err != nil {
		return generationformat.SegmentRef{}, err
	}

	ref := generationformat.SegmentRef{ObjectID: ObjectID(vectorsRef, graphRef), Vectors: vectorsRef, Graph: graphRef}
	storedPath := s.layout.Segment(ref.ObjectID)
	if err := s.layout.EnsureContained(storedPath); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := s.checkpoints.Before(ctx, files.CheckpointRenameSegment); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if _, err := os.Lstat(storedPath); err == nil {
		if err := s.Verify(ctx, ref); err != nil {
			return generationformat.SegmentRef{}, err
		}
		if err := persistfs.SyncDirectory(s.layout.Segments); err != nil {
			return generationformat.SegmentRef{}, err
		}
		if err := os.RemoveAll(segmentTemp); err != nil {
			return generationformat.SegmentRef{}, err
		}
		owned = false
	} else if !errors.Is(err, os.ErrNotExist) {
		return generationformat.SegmentRef{}, err
	} else {
		if err := os.Rename(segmentTemp, storedPath); err != nil {
			return generationformat.SegmentRef{}, fmt.Errorf("semanticpersist: install segment: %w", err)
		}
		owned = false
		if err := persistfs.SyncDirectory(s.layout.Segments); err != nil {
			return generationformat.SegmentRef{}, err
		}
	}
	if err := s.checkpoints.After(files.CheckpointRenameSegment); err != nil {
		return generationformat.SegmentRef{}, err
	}
	return ref, nil
}

func (s Store) writeVectors(ctx context.Context, path string, source *matrix.Matrix) (generationformat.FileRef, error) {
	ref, err := writeSegmentFile(path, func(writer io.Writer) (generationformat.FileRef, error) {
		metadata, err := matrix.WriteMatrixFile(ctx, writer, source, s.limits.MatrixFormatConfig())
		return generationformat.FileRef{Size: metadata.Size, SHA256: metadata.SHA256}, err
	})
	if err != nil {
		return generationformat.FileRef{}, err
	}
	if ref.Size > s.limits.MaxFileBytes || ref.Size > s.limits.MaxVectorBytes+matrix.MatrixFileOverhead {
		return generationformat.FileRef{}, files.ErrLimitExceeded
	}
	return ref, nil
}

func (s Store) writeGraph(ctx context.Context, path string, index *hnsw.Index, vectors generationformat.FileRef) (generationformat.FileRef, error) {
	ref, err := writeSegmentFile(path, func(writer io.Writer) (generationformat.FileRef, error) {
		metadata, err := index.WriteGraph(ctx, writer, graphBinding(vectors))
		return generationformat.FileRef{Size: metadata.Size, SHA256: metadata.SHA256}, err
	})
	if err != nil {
		return generationformat.FileRef{}, err
	}
	if ref.Size > min(s.limits.MaxFileBytes, s.limits.MaxGraphBytes) {
		return generationformat.FileRef{}, files.ErrLimitExceeded
	}
	return ref, nil
}

func writeSegmentFile(
	path string,
	write func(io.Writer) (generationformat.FileRef, error),
) (generationformat.FileRef, error) {
	var ref generationformat.FileRef
	err := persistfs.WriteExclusiveFile(path, 0o600, func(writer io.Writer) error {
		var err error
		ref, err = write(writer)
		return err
	})
	if err != nil {
		return generationformat.FileRef{}, files.MapFormatError(err)
	}
	return ref, nil
}

func (s Store) SyncReused(ctx context.Context) error {
	if err := s.checkpoints.Before(ctx, files.CheckpointSyncReusedSegments); err != nil {
		return err
	}
	if err := persistfs.SyncDirectory(s.layout.Segments); err != nil {
		return err
	}
	if err := s.checkpoints.After(files.CheckpointSyncReusedSegments); err != nil {
		return err
	}
	return nil
}

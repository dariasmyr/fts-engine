package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/persistfs"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func (o *Operation) PutSegment(ctx context.Context, index *hnsw.Index) (generationformat.SegmentRef, error) {
	layout, checkpoints := o.layout, o.settings.Checkpoints
	segmentTemp, err := os.MkdirTemp(layout.Segments, ".tmp-seg-")
	if err != nil {
		return generationformat.SegmentRef{}, fmt.Errorf("semanticpersist: create segment temp: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(segmentTemp)
		}
	}()

	if err := checkpoints.Before(ctx, CheckpointWriteVectors); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if index == nil || index.Matrix() == nil {
		return generationformat.SegmentRef{}, ErrCorrupt
	}
	vectorsRef, err := o.writeVectors(ctx, filepath.Join(segmentTemp, VectorsFileName), index.Matrix())
	if err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := checkpoints.After(CheckpointWriteVectors); err != nil {
		return generationformat.SegmentRef{}, err
	}

	if err := checkpoints.Before(ctx, CheckpointWriteGraph); err != nil {
		return generationformat.SegmentRef{}, err
	}
	graphRef, err := o.writeGraph(ctx, filepath.Join(segmentTemp, GraphFileName), index, vectorsRef)
	if err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := checkpoints.After(CheckpointWriteGraph); err != nil {
		return generationformat.SegmentRef{}, err
	}

	if err := checkpoints.Before(ctx, CheckpointSyncSegment); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := persistfs.SyncDirectory(segmentTemp); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := checkpoints.After(CheckpointSyncSegment); err != nil {
		return generationformat.SegmentRef{}, err
	}

	ref := generationformat.SegmentRef{ObjectID: ObjectID(vectorsRef, graphRef), Vectors: vectorsRef, Graph: graphRef}
	storedPath := layout.Segment(ref.ObjectID)
	if err := layout.EnsureContained(storedPath); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if err := checkpoints.Before(ctx, CheckpointRenameSegment); err != nil {
		return generationformat.SegmentRef{}, err
	}
	if _, err := os.Lstat(storedPath); err == nil {
		if err := o.VerifyAndSyncSegmentFiles(ctx, ref); err != nil {
			return generationformat.SegmentRef{}, err
		}
		if err := persistfs.SyncDirectory(layout.Segments); err != nil {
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
		if err := persistfs.SyncDirectory(layout.Segments); err != nil {
			return generationformat.SegmentRef{}, err
		}
	}
	if err := checkpoints.After(CheckpointRenameSegment); err != nil {
		return generationformat.SegmentRef{}, err
	}
	return ref, nil
}

func (o *Operation) writeVectors(ctx context.Context, path string, source *matrix.Matrix) (generationformat.FileRef, error) {
	limits := o.settings.Limits
	ref, err := writeSegmentFile(path, func(writer io.Writer) (generationformat.FileRef, error) {
		metadata, err := matrix.Write(ctx, writer, source, limits.MatrixFormatConfig())
		return generationformat.FileRef{Size: metadata.Size, SHA256: metadata.SHA256}, err
	})
	if err != nil {
		return generationformat.FileRef{}, err
	}
	if ref.Size > limits.MaxFileBytes || ref.Size > limits.MaxVectorBytes+matrix.FileOverhead {
		return generationformat.FileRef{}, ErrLimitExceeded
	}
	return ref, nil
}

func (o *Operation) writeGraph(ctx context.Context, path string, index *hnsw.Index, vectors generationformat.FileRef) (generationformat.FileRef, error) {
	ref, err := writeSegmentFile(path, func(writer io.Writer) (generationformat.FileRef, error) {
		metadata, err := index.WriteGraph(ctx, writer, hnsw.GraphBinding(vectors))
		return generationformat.FileRef(metadata.GraphBinding), err
	})
	if err != nil {
		return generationformat.FileRef{}, err
	}
	limits := o.settings.Limits
	if ref.Size > min(limits.MaxFileBytes, limits.MaxGraphBytes) {
		return generationformat.FileRef{}, ErrLimitExceeded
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
		return generationformat.FileRef{}, MapFormatError(err)
	}
	return ref, nil
}

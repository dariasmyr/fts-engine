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

// PutSegment reuses a matching ref from CURRENT or installs the segment using
// content addressing. A zero candidate skips the identity probe.
func (o *Operation) PutSegment(ctx context.Context, index *hnsw.Index, candidate generationformat.SegmentRef) (generationformat.SegmentRef, error) {
	if candidate.ObjectID != "" {
		matches, err := o.matchesSegment(ctx, index, candidate)
		if err != nil {
			return generationformat.SegmentRef{}, err
		}
		if matches {
			checkpoints := o.settings.Checkpoints
			if err := checkpoints.Before(ctx, CheckpointVerifyReusedSegment); err != nil {
				return generationformat.SegmentRef{}, err
			}
			// Skip per-segment sync only for objects referenced by CURRENT:
			// their files and directory must already be durable on this filesystem.
			// A matching hash proves integrity, not durability; a fresh copy may
			// still be in the OS page cache. See docs/semantic-incremental-save.md.
			if err := o.verifySegmentFiles(ctx, candidate, verifyOnly); err != nil {
				return generationformat.SegmentRef{}, err
			}
			if err := checkpoints.After(CheckpointVerifyReusedSegment); err != nil {
				return generationformat.SegmentRef{}, err
			}
			return candidate, nil
		}
	}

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
		if err := o.verifyAndSyncExistingSegment(ctx, ref); err != nil {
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

// Compute the refs using the current encoders. In particular a historical SVEC
// v2 ref will not match the v3 output, even for an identical matrix.
func (o *Operation) matchesSegment(ctx context.Context, index *hnsw.Index, candidate generationformat.SegmentRef) (bool, error) {
	if index == nil || index.Matrix() == nil {
		return false, ErrCorrupt
	}
	vectors, err := o.encodeVectors(ctx, io.Discard, index.Matrix())
	if err != nil || vectors != candidate.Vectors {
		return false, MapFormatError(err)
	}
	graph, err := encodeGraph(ctx, io.Discard, index, vectors)
	if err != nil {
		return false, MapFormatError(err)
	}
	return graph == candidate.Graph, nil
}

func (o *Operation) verifyAndSyncExistingSegment(ctx context.Context, ref generationformat.SegmentRef) error {
	if err := o.VerifyAndSyncSegmentFiles(ctx, ref); err != nil {
		return err
	}
	return persistfs.SyncDirectory(o.layout.Segments)
}

func (o *Operation) encodeVectors(ctx context.Context, writer io.Writer, source *matrix.Matrix) (generationformat.FileRef, error) {
	metadata, err := matrix.Write(ctx, writer, source, o.settings.Limits.MatrixFormatConfig())
	return generationformat.FileRef{Size: metadata.Size, SHA256: metadata.SHA256}, err
}

func encodeGraph(ctx context.Context, writer io.Writer, index *hnsw.Index, vectors generationformat.FileRef) (generationformat.FileRef, error) {
	metadata, err := index.WriteGraph(ctx, writer, hnsw.GraphBinding(vectors))
	return generationformat.FileRef(metadata.GraphBinding), err
}

func (o *Operation) writeVectors(ctx context.Context, path string, source *matrix.Matrix) (generationformat.FileRef, error) {
	limits := o.settings.Limits
	ref, err := writeFile(path, func(writer io.Writer) (generationformat.FileRef, error) {
		return o.encodeVectors(ctx, writer, source)
	})
	if err != nil {
		return generationformat.FileRef{}, err
	}
	if ref.Size > limits.maxVectorFileBytes() {
		return generationformat.FileRef{}, ErrLimitExceeded
	}
	return ref, nil
}

func (o *Operation) writeGraph(ctx context.Context, path string, index *hnsw.Index, vectors generationformat.FileRef) (generationformat.FileRef, error) {
	ref, err := writeFile(path, func(writer io.Writer) (generationformat.FileRef, error) {
		return encodeGraph(ctx, writer, index, vectors)
	})
	if err != nil {
		return generationformat.FileRef{}, err
	}
	limits := o.settings.Limits
	if ref.Size > limits.maxGraphFileBytes() {
		return generationformat.FileRef{}, ErrLimitExceeded
	}
	return ref, nil
}

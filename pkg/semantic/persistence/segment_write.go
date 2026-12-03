package persistence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/generationcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

// putSegment reuses a matching ref from CURRENT or installs the segment using
// content addressing. A zero candidate skips the identity probe.
func (o *operation) putSegment(ctx context.Context, index *hnsw.Index, candidate generationcodec.SegmentRef, known bool) (generationcodec.SegmentRef, error) {
	if candidate.SegmentDirName != "" {
		matches := known
		if !known {
			var err error
			matches, err = o.matchesSegment(ctx, index, candidate)
			if err != nil {
				return generationcodec.SegmentRef{}, err
			}
		}
		if matches {
			checkpoints := o.settings.checkpoints
			if err := checkpoints.before(ctx, checkpointVerifyReusedSegment); err != nil {
				return generationcodec.SegmentRef{}, err
			}
			// Skip per-segment sync only for objects referenced by CURRENT:
			// their files and directory must already be durable on this filesystem.
			// A matching hash proves integrity, not durability; a fresh copy may
			// still be in the OS page cache. See docs/semantic-incremental-save.md.
			if err := o.verifySegmentFiles(ctx, candidate, verifyOnly); err != nil {
				return generationcodec.SegmentRef{}, err
			}
			if err := checkpoints.after(checkpointVerifyReusedSegment); err != nil {
				return generationcodec.SegmentRef{}, err
			}
			return candidate, nil
		}
	}

	layout, checkpoints := o.layout, o.settings.checkpoints
	segmentTemp, err := os.MkdirTemp(layout.segments, ".tmp-seg-")
	if err != nil {
		return generationcodec.SegmentRef{}, fmt.Errorf("semanticpersist: create segment temp: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(segmentTemp)
		}
	}()

	if err := checkpoints.before(ctx, checkpointWriteVectors); err != nil {
		return generationcodec.SegmentRef{}, err
	}
	if index == nil || index.Vectors() == nil {
		return generationcodec.SegmentRef{}, ErrCorrupt
	}
	vectorsRef, err := o.writeVectors(ctx, filepath.Join(segmentTemp, storedVectorsFileName), index.Vectors())
	if err != nil {
		return generationcodec.SegmentRef{}, err
	}
	if err := checkpoints.after(checkpointWriteVectors); err != nil {
		return generationcodec.SegmentRef{}, err
	}

	if err := checkpoints.before(ctx, checkpointWriteGraph); err != nil {
		return generationcodec.SegmentRef{}, err
	}
	graphRef, err := o.writeGraph(ctx, filepath.Join(segmentTemp, storedGraphFileName), index, vectorsRef)
	if err != nil {
		return generationcodec.SegmentRef{}, err
	}
	if err := checkpoints.after(checkpointWriteGraph); err != nil {
		return generationcodec.SegmentRef{}, err
	}

	if err := checkpoints.before(ctx, checkpointSyncSegment); err != nil {
		return generationcodec.SegmentRef{}, err
	}
	if err := fsio.SyncDirectory(segmentTemp); err != nil {
		return generationcodec.SegmentRef{}, err
	}
	if err := checkpoints.after(checkpointSyncSegment); err != nil {
		return generationcodec.SegmentRef{}, err
	}

	ref := generationcodec.SegmentRef{SegmentDirName: objectID(vectorsRef, graphRef), VectorsFile: vectorsRef, GraphFile: graphRef}
	storedPath := layout.segment(ref.SegmentDirName)
	if err := layout.ensureContained(storedPath); err != nil {
		return generationcodec.SegmentRef{}, err
	}
	if err := checkpoints.before(ctx, checkpointRenameSegment); err != nil {
		return generationcodec.SegmentRef{}, err
	}
	if _, err := os.Lstat(storedPath); err == nil {
		if err := o.verifyAndSyncExistingSegment(ctx, ref); err != nil {
			return generationcodec.SegmentRef{}, err
		}
		if err := os.RemoveAll(segmentTemp); err != nil {
			return generationcodec.SegmentRef{}, err
		}
		owned = false
	} else if !errors.Is(err, os.ErrNotExist) {
		return generationcodec.SegmentRef{}, err
	} else {
		if err := os.Rename(segmentTemp, storedPath); err != nil {
			return generationcodec.SegmentRef{}, fmt.Errorf("semanticpersist: install segment: %w", err)
		}
		owned = false
		if err := fsio.SyncDirectory(layout.segments); err != nil {
			return generationcodec.SegmentRef{}, err
		}
	}
	if err := checkpoints.after(checkpointRenameSegment); err != nil {
		return generationcodec.SegmentRef{}, err
	}
	return ref, nil
}

// Compute the refs when no physical identity has been confirmed.
func (o *operation) matchesSegment(ctx context.Context, index *hnsw.Index, candidate generationcodec.SegmentRef) (bool, error) {
	if err := o.settings.checkpoints.before(ctx, checkpointIdentityProbe); err != nil {
		return false, err
	}
	if index == nil || index.Vectors() == nil {
		return false, ErrCorrupt
	}
	vectors, err := o.encodeVectors(ctx, io.Discard, index.Vectors())
	if err != nil || vectors != candidate.VectorsFile {
		return false, mapFormatError(err)
	}
	graph, err := encodeGraph(ctx, io.Discard, index, vectors)
	if err != nil {
		return false, mapFormatError(err)
	}
	return graph == candidate.GraphFile, nil
}

func (o *operation) verifyAndSyncExistingSegment(ctx context.Context, ref generationcodec.SegmentRef) error {
	if err := o.verifyAndSyncSegmentFiles(ctx, ref); err != nil {
		return err
	}
	return fsio.SyncDirectory(o.layout.segments)
}

func (o *operation) encodeVectors(ctx context.Context, writer io.Writer, source *store.Dense) (generationcodec.FileRef, error) {
	metadata, err := store.Write(ctx, writer, source, o.settings.limits.matrixFormatConfig())
	return metadata.FileRef, err
}

func encodeGraph(ctx context.Context, writer io.Writer, index *hnsw.Index, vectors generationcodec.FileRef) (generationcodec.FileRef, error) {
	metadata, err := index.WriteGraph(ctx, writer, vectors)
	return metadata.FileRef, err
}

func (o *operation) writeVectors(ctx context.Context, path string, source *store.Dense) (generationcodec.FileRef, error) {
	limits := o.settings.limits
	ref, err := writeFile(path, func(writer io.Writer) (generationcodec.FileRef, error) {
		return o.encodeVectors(ctx, writer, source)
	})
	if err != nil {
		return generationcodec.FileRef{}, err
	}
	if ref.Size > limits.maxVectorFileBytes() {
		return generationcodec.FileRef{}, ErrLimitExceeded
	}
	return ref, nil
}

func (o *operation) writeGraph(ctx context.Context, path string, index *hnsw.Index, vectors generationcodec.FileRef) (generationcodec.FileRef, error) {
	ref, err := writeFile(path, func(writer io.Writer) (generationcodec.FileRef, error) {
		return encodeGraph(ctx, writer, index, vectors)
	})
	if err != nil {
		return generationcodec.FileRef{}, err
	}
	limits := o.settings.limits
	if ref.Size > limits.maxGraphFileBytes() {
		return generationcodec.FileRef{}, ErrLimitExceeded
	}
	return ref, nil
}

package persistence

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func (d *lockedDirectory) verifyReusedSegment(ctx context.Context, candidate manifestcodec.SegmentRef) error {
	if err := d.checkpoints.before(ctx, checkpointVerifyReusedSegment); err != nil {
		return err
	}
	// CURRENT references already-installed files: verify both hashes, without
	// repeating their sync. A content-address collision takes the sync path below.
	if err := d.verifySegmentFiles(ctx, candidate, verifyOnly); err != nil {
		return err
	}
	return d.checkpoints.after(checkpointVerifyReusedSegment)
}

func (d *lockedDirectory) writeSegment(ctx context.Context, index *hnsw.Index) (manifestcodec.SegmentRef, error) {

	segmentTemp, err := os.MkdirTemp(d.layout.segments, ".tmp-seg-")
	if err != nil {
		return manifestcodec.SegmentRef{}, fmt.Errorf("semantic/persistence: create segment temp: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(segmentTemp)
		}
	}()

	if err := d.checkpoints.before(ctx, checkpointWriteVectors); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	rows, ok := index.Vectors().(*vector.Float32Matrix)
	if !ok || rows == nil {
		return manifestcodec.SegmentRef{}, ErrCorrupt
	}
	vectorsRef, err := writeVectors(ctx, d.limits, filepath.Join(segmentTemp, storedVectorsFileName), rows)
	if err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := d.checkpoints.after(checkpointWriteVectors); err != nil {
		return manifestcodec.SegmentRef{}, err
	}

	if err := d.checkpoints.before(ctx, checkpointWriteGraph); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	graphRef, err := writeGraph(ctx, d.limits, filepath.Join(segmentTemp, storedGraphFileName), index, vectorsRef)
	if err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := d.checkpoints.after(checkpointWriteGraph); err != nil {
		return manifestcodec.SegmentRef{}, err
	}

	if err := d.checkpoints.before(ctx, checkpointSyncSegment); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := fsio.SyncDirectory(segmentTemp); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := d.checkpoints.after(checkpointSyncSegment); err != nil {
		return manifestcodec.SegmentRef{}, err
	}

	ref := manifestcodec.SegmentRef{SegmentDirName: objectID(vectorsRef, graphRef), VectorsFile: vectorsRef, GraphFile: graphRef}
	storedPath := d.layout.segment(ref.SegmentDirName)
	if err := d.layout.ensureContained(storedPath); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := d.checkpoints.before(ctx, checkpointRenameSegment); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if _, err := os.Lstat(storedPath); err == nil {
		if err := d.verifyAndSyncExistingSegment(ctx, ref); err != nil {
			return manifestcodec.SegmentRef{}, err
		}
		if err := os.RemoveAll(segmentTemp); err != nil {
			return manifestcodec.SegmentRef{}, err
		}
		owned = false
	} else if !errors.Is(err, os.ErrNotExist) {
		return manifestcodec.SegmentRef{}, err
	} else {
		if err := os.Rename(segmentTemp, storedPath); err != nil {
			return manifestcodec.SegmentRef{}, fmt.Errorf("semantic/persistence: install segment: %w", err)
		}
		owned = false
		if err := fsio.SyncDirectory(d.layout.segments); err != nil {
			return manifestcodec.SegmentRef{}, err
		}
	}
	if err := d.checkpoints.after(checkpointRenameSegment); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	return ref, nil
}

// Compute the refs when no physical identity has been confirmed.
func matchesSegment(ctx context.Context, limits Limits, checkpoints checkpoints, index *hnsw.Index, candidate manifestcodec.SegmentRef) (bool, error) {
	if err := checkpoints.before(ctx, checkpointIdentityProbe); err != nil {
		return false, err
	}
	rows, ok := index.Vectors().(*vector.Float32Matrix)
	if !ok || rows == nil {
		return false, ErrCorrupt
	}
	vectors, err := encodeVectors(ctx, limits, io.Discard, rows)
	if err != nil || vectors != candidate.VectorsFile {
		return false, mapFormatError(err)
	}
	graph, err := encodeGraph(ctx, io.Discard, index, vectors)
	if err != nil {
		return false, mapFormatError(err)
	}
	return graph == candidate.GraphFile, nil
}

func (d *lockedDirectory) verifyAndSyncExistingSegment(ctx context.Context, ref manifestcodec.SegmentRef) error {
	if err := d.verifySegmentFiles(ctx, ref, verifyAndSync); err != nil {
		return err
	}
	return fsio.SyncDirectory(d.layout.segments)
}

func encodeVectors(ctx context.Context, limits Limits, writer io.Writer, source *vector.Float32Matrix) (manifestcodec.FileRef, error) {
	metadata, err := vector.Write(ctx, writer, source, limits.vectorFileLimits())
	return metadata.FileRef, err
}

func encodeGraph(ctx context.Context, writer io.Writer, index *hnsw.Index, vectors manifestcodec.FileRef) (manifestcodec.FileRef, error) {
	metadata, err := index.WriteGraph(ctx, writer, vectors)
	return metadata.FileRef, err
}

func writeVectors(ctx context.Context, limits Limits, path string, source *vector.Float32Matrix) (manifestcodec.FileRef, error) {

	ref, err := writeFile(path, func(writer io.Writer) (manifestcodec.FileRef, error) {
		return encodeVectors(ctx, limits, writer, source)
	})
	if err != nil {
		return manifestcodec.FileRef{}, err
	}
	if ref.Size > limits.maxVectorFileBytes() {
		return manifestcodec.FileRef{}, ErrLimitExceeded
	}
	return ref, nil
}

func writeGraph(ctx context.Context, limits Limits, path string, index *hnsw.Index, vectors manifestcodec.FileRef) (manifestcodec.FileRef, error) {
	ref, err := writeFile(path, func(writer io.Writer) (manifestcodec.FileRef, error) {
		return encodeGraph(ctx, writer, index, vectors)
	})
	if err != nil {
		return manifestcodec.FileRef{}, err
	}

	if ref.Size > limits.maxGraphFileBytes() {
		return manifestcodec.FileRef{}, ErrLimitExceeded
	}
	return ref, nil
}

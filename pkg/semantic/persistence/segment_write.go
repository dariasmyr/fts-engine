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
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
)

// putSegment reuses a matching ref from CURRENT or installs the segment using
// content addressing. A zero candidate skips the identity probe.
func putSegment(ctx context.Context, layout layout, limits Limits, checkpoints checkpoints, index *hnsw.Index, candidate manifestcodec.SegmentRef, known bool) (manifestcodec.SegmentRef, error) {
	if candidate.SegmentDirName != "" {
		matches, err := tryReuseSegment(ctx, layout, limits, checkpoints, index, candidate, known)
		if err != nil {
			return manifestcodec.SegmentRef{}, err
		}
		if matches {
			return candidate, nil
		}
	}
	return writeSegment(ctx, layout, limits, checkpoints, index)
}

func tryReuseSegment(ctx context.Context, layout layout, limits Limits, checkpoints checkpoints, index *hnsw.Index, candidate manifestcodec.SegmentRef, known bool) (bool, error) {
	if !known {
		matches, err := matchesSegment(ctx, limits, checkpoints, index, candidate)
		if err != nil || !matches {
			return false, err
		}
	}
	if err := checkpoints.before(ctx, checkpointVerifyReusedSegment); err != nil {
		return false, err
	}
	// CURRENT references already-installed files: verify both hashes, without
	// repeating their sync. A content-address collision takes the sync path below.
	if err := verifySegmentFiles(ctx, layout, limits, candidate, verifyOnly); err != nil {
		return false, err
	}
	if err := checkpoints.after(checkpointVerifyReusedSegment); err != nil {
		return false, err
	}
	return true, nil
}

func writeSegment(ctx context.Context, layout layout, limits Limits, checkpoints checkpoints, index *hnsw.Index) (manifestcodec.SegmentRef, error) {

	segmentTemp, err := os.MkdirTemp(layout.segments, ".tmp-seg-")
	if err != nil {
		return manifestcodec.SegmentRef{}, fmt.Errorf("semantic/persistence: create segment temp: %w", err)
	}
	owned := true
	defer func() {
		if owned {
			_ = os.RemoveAll(segmentTemp)
		}
	}()

	if err := checkpoints.before(ctx, checkpointWriteVectors); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if index == nil || index.Vectors() == nil {
		return manifestcodec.SegmentRef{}, ErrCorrupt
	}
	vectorsRef, err := writeVectors(ctx, limits, filepath.Join(segmentTemp, storedVectorsFileName), index.Vectors())
	if err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := checkpoints.after(checkpointWriteVectors); err != nil {
		return manifestcodec.SegmentRef{}, err
	}

	if err := checkpoints.before(ctx, checkpointWriteGraph); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	graphRef, err := writeGraph(ctx, limits, filepath.Join(segmentTemp, storedGraphFileName), index, vectorsRef)
	if err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := checkpoints.after(checkpointWriteGraph); err != nil {
		return manifestcodec.SegmentRef{}, err
	}

	if err := checkpoints.before(ctx, checkpointSyncSegment); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := fsio.SyncDirectory(segmentTemp); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := checkpoints.after(checkpointSyncSegment); err != nil {
		return manifestcodec.SegmentRef{}, err
	}

	ref := manifestcodec.SegmentRef{SegmentDirName: objectID(vectorsRef, graphRef), VectorsFile: vectorsRef, GraphFile: graphRef}
	storedPath := layout.segment(ref.SegmentDirName)
	if err := layout.ensureContained(storedPath); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if err := checkpoints.before(ctx, checkpointRenameSegment); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	if _, err := os.Lstat(storedPath); err == nil {
		if err := verifyAndSyncExistingSegment(ctx, layout, limits, ref); err != nil {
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
		if err := fsio.SyncDirectory(layout.segments); err != nil {
			return manifestcodec.SegmentRef{}, err
		}
	}
	if err := checkpoints.after(checkpointRenameSegment); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	return ref, nil
}

// Compute the refs when no physical identity has been confirmed.
func matchesSegment(ctx context.Context, limits Limits, checkpoints checkpoints, index *hnsw.Index, candidate manifestcodec.SegmentRef) (bool, error) {
	if err := checkpoints.before(ctx, checkpointIdentityProbe); err != nil {
		return false, err
	}
	if index == nil || index.Vectors() == nil {
		return false, ErrCorrupt
	}
	vectors, err := encodeVectors(ctx, limits, io.Discard, index.Vectors())
	if err != nil || vectors != candidate.VectorsFile {
		return false, mapFormatError(err)
	}
	graph, err := encodeGraph(ctx, io.Discard, index, vectors)
	if err != nil {
		return false, mapFormatError(err)
	}
	return graph == candidate.GraphFile, nil
}

func verifyAndSyncExistingSegment(ctx context.Context, layout layout, limits Limits, ref manifestcodec.SegmentRef) error {
	if err := verifySegmentFiles(ctx, layout, limits, ref, verifyAndSync); err != nil {
		return err
	}
	return fsio.SyncDirectory(layout.segments)
}

func encodeVectors(ctx context.Context, limits Limits, writer io.Writer, source *store.Dense) (manifestcodec.FileRef, error) {
	metadata, err := store.Write(ctx, writer, source, limits.vectorFileLimits())
	return metadata.FileRef, err
}

func encodeGraph(ctx context.Context, writer io.Writer, index *hnsw.Index, vectors manifestcodec.FileRef) (manifestcodec.FileRef, error) {
	metadata, err := index.WriteGraph(ctx, writer, vectors)
	return metadata.FileRef, err
}

func writeVectors(ctx context.Context, limits Limits, path string, source *store.Dense) (manifestcodec.FileRef, error) {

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

package index

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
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

func (d *lockedDirectory) writeSegment(ctx context.Context, index *hnsw.Index, canonical iter.Seq2[vector.Vector, error]) (manifestcodec.SegmentRef, error) {

	segmentTemp, err := os.MkdirTemp(d.layout.Segments, ".tmp-seg-")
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
	vectorsRef, err := storage.WriteFile(filepath.Join(segmentTemp, storage.VectorsFileName), func(w io.Writer) (vector.FileRef, error) {
		meta, err := vector.WriteVectors(ctx, w, index.Vectors().Spec(), index.Len(), canonical, d.limits.vectorFileLimits())
		return meta.FileRef, err
	})
	if err != nil {
		return manifestcodec.SegmentRef{}, mapFormatError(err)
	}
	if vectorsRef.Size > d.limits.maxVectorFileBytes() {
		return manifestcodec.SegmentRef{}, ErrLimitExceeded
	}
	if err := d.checkpoints.after(checkpointWriteVectors); err != nil {
		return manifestcodec.SegmentRef{}, err
	}

	if err := d.checkpoints.before(ctx, checkpointWriteGraph); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	graphRef, err := writeGraph(ctx, d.limits, filepath.Join(segmentTemp, storage.GraphFileName), index, vectorsRef)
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
	storedPath := d.layout.Segment(ref.SegmentDirName)
	if !d.layout.Contains(storedPath) {
		return manifestcodec.SegmentRef{}, ErrPathEscape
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
		if err := fsio.SyncDirectory(d.layout.Segments); err != nil {
			return manifestcodec.SegmentRef{}, err
		}
	}
	if err := d.checkpoints.after(checkpointRenameSegment); err != nil {
		return manifestcodec.SegmentRef{}, err
	}
	return ref, nil
}

// verifyGraphIdentity checks the graph binding when the cache is cold.
func verifyGraphIdentity(ctx context.Context, checkpoints checkpoints, index *hnsw.Index, candidate manifestcodec.SegmentRef) error {
	if err := checkpoints.before(ctx, checkpointIdentityProbe); err != nil {
		return err
	}
	graph, err := encodeGraph(ctx, io.Discard, index, candidate.VectorsFile)
	if err != nil {
		return mapFormatError(err)
	}
	if graph != candidate.GraphFile {
		return ErrStaleGeneration
	}
	return nil
}

func (d *lockedDirectory) verifyAndSyncExistingSegment(ctx context.Context, ref manifestcodec.SegmentRef) error {
	if err := d.verifySegmentFiles(ctx, ref, verifyAndSync); err != nil {
		return err
	}
	return fsio.SyncDirectory(d.layout.Segments)
}

func encodeGraph(ctx context.Context, writer io.Writer, index *hnsw.Index, vectors binio.FileRef) (binio.FileRef, error) {
	metadata, err := index.WriteGraph(ctx, writer, vectors)
	return metadata.FileRef, err
}

func writeGraph(ctx context.Context, limits Limits, path string, index *hnsw.Index, vectors binio.FileRef) (binio.FileRef, error) {
	ref, err := storage.WriteFile(path, func(writer io.Writer) (binio.FileRef, error) {
		return encodeGraph(ctx, writer, index, vectors)
	})
	if err != nil {
		return binio.FileRef{}, mapFormatError(err)
	}

	if ref.Size > limits.maxGraphFileBytes() {
		return binio.FileRef{}, ErrLimitExceeded
	}
	return ref, nil
}

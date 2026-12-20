package index

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/storage"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

type segmentVerification bool

const (
	verifyOnly    segmentVerification = false
	verifyAndSync segmentVerification = true
)

func (d *lockedDirectory) verifySegmentFiles(ctx context.Context, ref manifestcodec.SegmentRef, mode segmentVerification) error {
	path, err := existingObjectPath(d.layout, ref)
	if err != nil {
		return err
	}

	if err := verifyReferencedFile(
		ctx,
		filepath.Join(path, storage.VectorsFileName),
		ref.VectorsFile,
		d.limits.maxVectorFileBytes(),
		mode,
	); err != nil {
		return err
	}
	if err := verifyReferencedFile(
		ctx,
		filepath.Join(path, storage.GraphFileName),
		ref.GraphFile,
		d.limits.maxGraphFileBytes(),
		mode,
	); err != nil {
		return err
	}
	if mode == verifyAndSync {
		return fsio.SyncDirectory(path)
	}
	return nil
}

func getSegment(
	ctx context.Context,
	layout storage.Layout, limits Limits, ref manifestcodec.SegmentRef,
	config hnsw.Config,
	representation vector.Representation,
) (*hnsw.Index, error) {
	path, err := existingObjectPath(layout, ref)
	if err != nil {
		return nil, err
	}

	vectors, err := readReferencedFile(
		filepath.Join(path, storage.VectorsFileName),
		ref.VectorsFile,
		limits.maxVectorFileBytes(),
		func(reader io.Reader) (vector.Matrix, error) {
			vectors, metadata, err := vector.ReadMatrix(ctx, reader, ref.VectorsFile.Size, limits.vectorFileLimits(), representation)
			if err != nil {
				return nil, err
			}
			if metadata.FileRef != ref.VectorsFile {
				return nil, fmt.Errorf("%w: vector file disagrees with manifest", ErrCorrupt)
			}
			return vectors, nil
		},
	)
	if err != nil {
		return nil, err
	}
	if vectors == nil {
		return nil, ErrCorrupt
	}
	graphLimit := limits.maxGraphFileBytes()
	graphLimits := hnsw.DecodeLimits{
		MaxGraphBytes: graphLimit, MaxVectorBytes: limits.MaxVectorBytes, MaxLinks: limits.MaxGraphLinks,
		MaxDimensions: limits.MaxDimensions, MaxVectors: limits.MaxVectors,
	}
	index, err := readReferencedFile(
		filepath.Join(path, storage.GraphFileName),
		ref.GraphFile,
		graphLimit,
		func(reader io.Reader) (*hnsw.Index, error) {
			index, metadata, err := hnsw.ReadGraph(ctx, reader, ref.GraphFile.Size, vectors, ref.VectorsFile, graphLimits, config)
			// Both the build config and the graph came from this generation.
			if errors.Is(err, hnsw.ErrInvalidConfig) {
				return nil, classifiedError{ErrCorrupt, err}
			}
			if err != nil {
				return nil, err
			}
			if metadata.FileRef != ref.GraphFile {
				return nil, fmt.Errorf("%w: graph file disagrees with manifest", ErrCorrupt)
			}
			return index, nil
		},
	)
	if err != nil {
		return nil, err
	}
	if err := validateSegmentLimits(index, limits); err != nil {
		return nil, err
	}
	return index, nil
}

// validateSegmentLimits applies external storage budgets to an immutable index.
func validateSegmentLimits(index *hnsw.Index, limits Limits) error {
	if index.Vectors() == nil {
		return ErrCorrupt
	}
	dimensions := index.Dimensions()
	length := index.Len()
	graphStats := index.Stats()
	if dimensions <= 0 || dimensions > limits.MaxDimensions {
		return fmt.Errorf("%w: dimensions %d outside [1, MaxDimensions=%d]", ErrLimitExceeded, dimensions, limits.MaxDimensions)
	}
	if length < 0 || length > limits.MaxVectors {
		return fmt.Errorf("%w: vector count %d outside [0, MaxVectors=%d]", ErrLimitExceeded, length, limits.MaxVectors)
	}
	vectorFileBytes, err := vector.FileSize(length, dimensions)
	if err != nil {
		return fmt.Errorf("vector file size: %w", err)
	}
	if err := limits.checkVectorFileSize(vectorFileBytes); err != nil {
		return err
	}
	directedLinks, ok := binio.CheckedAddUint64(uint64(graphStats.Level0LinkCount), uint64(graphStats.UpperLinkCount))
	if !ok {
		return fmt.Errorf("%w: directed link count overflows uint64", ErrLimitExceeded)
	}
	if directedLinks > limits.MaxGraphLinks {
		return fmt.Errorf("%w: directed links %d exceed MaxGraphLinks=%d", ErrLimitExceeded, directedLinks, limits.MaxGraphLinks)
	}
	graphBytes, err := hnsw.GraphFileSize(graphStats)
	if err != nil {
		return fmt.Errorf("graph file size: %w", err)
	}
	return limits.checkGraphFileSize(graphBytes)
}

const segmentObjectIdentityDomain = "semantic-segment-object-v1"

func objectID(vectors, graph binio.FileRef) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte(segmentObjectIdentityDomain))

	var size [8]byte
	for _, ref := range []binio.FileRef{vectors, graph} {
		binary.LittleEndian.PutUint64(size[:], ref.Size)
		_, _ = hash.Write(size[:])
		_, _ = hash.Write(ref.SHA256[:])
	}

	return "seg-" + hex.EncodeToString(hash.Sum(nil))
}

func validObjectID(id string) bool {
	const prefix = "seg-"
	const hashHexLength = sha256.Size * 2

	if len(id) != len(prefix)+hashHexLength || !strings.HasPrefix(id, prefix) {
		return false
	}
	if filepath.IsAbs(id) || filepath.VolumeName(id) != "" || strings.ContainsAny(id, `/\\`) {
		return false
	}

	decoded, err := hex.DecodeString(strings.TrimPrefix(id, prefix))
	return err == nil && len(decoded) == sha256.Size && id == strings.ToLower(id)
}

func validSegmentRef(ref manifestcodec.SegmentRef) bool {
	return validObjectID(ref.SegmentDirName) && ref.SegmentDirName == objectID(ref.VectorsFile, ref.GraphFile)
}

func existingObjectPath(layout storage.Layout, ref manifestcodec.SegmentRef) (string, error) {
	if !validSegmentRef(ref) {
		return "", ErrCorrupt
	}
	path := layout.Segment(ref.SegmentDirName)
	if !layout.Contains(path) {
		return "", ErrPathEscape
	}
	if err := fsio.ValidateDirectory(path); err != nil {
		return "", corruptMissingReference(err)
	}
	return path, nil
}

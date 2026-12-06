package persistence

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/fsio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/persistence/internal/manifestcodec"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/store"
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
		filepath.Join(path, storedVectorsFileName),
		ref.VectorsFile,
		d.limits.maxVectorFileBytes(),
		mode,
	); err != nil {
		return err
	}
	if err := verifyReferencedFile(
		ctx,
		filepath.Join(path, storedGraphFileName),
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

type vectorLoader func(context.Context, *os.File, uint64, store.FileLimits) (*store.Dense, store.FileMetadata, error)

func (access VectorAccess) loader() (vectorLoader, error) {
	switch access {
	case VectorAccessHeap:
		return loadVectorsIntoHeap, nil
	case VectorAccessMmap:
		return nil, fmt.Errorf("semantic/persistence: mmap vector access: %w", errors.ErrUnsupported)
	default:
		return nil, fmt.Errorf("semantic/persistence: unknown vector access mode %d: %w", access, os.ErrInvalid)
	}
}

func loadVectorsIntoHeap(ctx context.Context, file *os.File, size uint64, limits store.FileLimits) (*store.Dense, store.FileMetadata, error) {
	return store.Read(ctx, sizeLimitedReader(file, size), size, limits)
}

func getSegment(
	ctx context.Context,
	layout layout, limits Limits, ref manifestcodec.SegmentRef,
	config hnsw.Config,
	loadVectors vectorLoader,
) (*hnsw.Index, error) {
	path, err := existingObjectPath(layout, ref)
	if err != nil {
		return nil, err
	}

	vectors, err := readReferencedFile(
		filepath.Join(path, storedVectorsFileName),
		ref.VectorsFile,
		limits.maxVectorFileBytes(),
		func(file *os.File) (*store.Dense, error) {
			vectors, metadata, err := loadVectors(ctx, file, ref.VectorsFile.Size, limits.vectorFileLimits())
			if err != nil {
				return nil, err
			}
			if metadata.FileRef != ref.VectorsFile {
				return nil, ErrCorrupt
			}
			return vectors, nil
		},
	)
	if err != nil {
		return nil, mapFormatError(err)
	}
	if vectors == nil {
		return nil, ErrCorrupt
	}
	graphLimit := limits.maxGraphFileBytes()
	graphLimits := hnsw.DecodeLimits{
		MaxGraphBytes: graphLimit, MaxVectorBytes: limits.MaxVectorBytes, MaxLinks: limits.MaxGraphLinks,
		MaxDimensions: limits.MaxDimensions, MaxVectors: limits.MaxVectors,
	}
	index, err := readFile(
		filepath.Join(path, storedGraphFileName),
		ref.GraphFile,
		graphLimit,
		func(reader io.Reader) (*hnsw.Index, error) {
			index, metadata, err := hnsw.ReadGraph(ctx, reader, ref.GraphFile.Size, vectors, ref.VectorsFile, graphLimits, config)
			if err != nil {
				return nil, err
			}
			if metadata.FileRef != ref.GraphFile {
				return nil, ErrCorrupt
			}
			return index, nil
		},
	)
	if err != nil {
		return nil, mapFormatError(err)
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
	if dimensions <= 0 || dimensions > limits.MaxDimensions || length < 0 || length > limits.MaxVectors {
		return ErrLimitExceeded
	}
	components, ok := binio.CheckedMultiplyUint64(uint64(length), uint64(dimensions))
	if !ok {
		return ErrLimitExceeded
	}
	vectorBytes, ok := binio.CheckedMultiplyUint64(components, 4)
	if !ok || vectorBytes > limits.MaxVectorBytes {
		return ErrLimitExceeded
	}
	vectorFileBytes, err := store.FileSize(length, dimensions)
	if err != nil || vectorFileBytes > limits.MaxFileBytes {
		return ErrLimitExceeded
	}
	directedLinks, ok := binio.CheckedAddUint64(uint64(graphStats.Level0LinkCount), uint64(graphStats.UpperLinkCount))
	if !ok || directedLinks > limits.MaxGraphLinks {
		return ErrLimitExceeded
	}
	graphBytes, err := hnsw.GraphFileSize(graphStats)
	if err != nil || graphBytes > limits.maxGraphFileBytes() {
		return ErrLimitExceeded
	}
	return nil
}

const segmentObjectIdentityDomain = "semantic-segment-object-v1"

func objectID(vectors, graph manifestcodec.FileRef) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte(segmentObjectIdentityDomain))

	var size [8]byte
	for _, ref := range []manifestcodec.FileRef{vectors, graph} {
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

func existingObjectPath(layout layout, ref manifestcodec.SegmentRef) (string, error) {
	if !validSegmentRef(ref) {
		return "", ErrCorrupt
	}
	path := layout.segment(ref.SegmentDirName)
	if err := layout.ensureContained(path); err != nil {
		return "", err
	}
	if err := validateDirectory(path); err != nil {
		return "", corruptMissingReference(err)
	}
	return path, nil
}

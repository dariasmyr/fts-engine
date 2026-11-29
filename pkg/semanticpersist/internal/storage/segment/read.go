package segment

import (
	"context"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storagefiles"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func (s Store) Open(
	ctx context.Context,
	ref generationformat.SegmentRef,
	config hnsw.Config,
) (*hnsw.Index, error) {
	path, err := s.existingObjectPath(ref)
	if err != nil {
		return nil, err
	}
	limits := s.Settings.Limits
	vectorsData, err := storagefiles.ReadReferencedFileWithoutHash(
		filepath.Join(path, storagefiles.VectorsFileName),
		ref.Vectors,
		min(limits.MaxFileBytes, limits.MaxVectorBytes+matrix.FileOverhead),
	)
	if err != nil {
		return nil, err
	}
	vectors, metadata, err := matrix.Decode(ctx, vectorsData, limits.MatrixFormatConfig())
	if err != nil {
		return nil, storagefiles.MapFormatError(err)
	}
	if metadata.Size != ref.Vectors.Size || metadata.SHA256 != ref.Vectors.SHA256 {
		return nil, storagefiles.ErrCorrupt
	}
	if vectors == nil {
		return nil, storagefiles.ErrCorrupt
	}
	graphFileData, err := storagefiles.ReadReferencedFileWithoutHash(
		filepath.Join(path, storagefiles.GraphFileName),
		ref.Graph,
		min(limits.MaxFileBytes, limits.MaxGraphBytes),
	)
	if err != nil {
		return nil, err
	}
	index, graphMetadata, err := hnsw.ReadGraph(
		ctx,
		graphFileData,
		vectors,
		hnsw.GraphBinding(ref.Vectors),
		hnsw.DecodeLimits{
			MaxGraphBytes:  min(limits.MaxFileBytes, limits.MaxGraphBytes),
			MaxVectorBytes: limits.MaxVectorBytes,
			MaxLinks:       limits.MaxGraphLinks,
			MaxDimensions:  limits.MaxDimensions,
			MaxVectors:     limits.MaxVectors,
		},
		config,
	)
	if err != nil {
		return nil, storagefiles.MapFormatError(err)
	}
	if graphMetadata.Size != ref.Graph.Size || graphMetadata.SHA256 != ref.Graph.SHA256 {
		return nil, storagefiles.ErrCorrupt
	}
	if err := ValidateLimits(index, limits); err != nil {
		return nil, err
	}
	return index, nil
}

// ValidateLimits applies external storage budgets to an immutable index.
func ValidateLimits(index *hnsw.Index, limits storagefiles.Limits) error {
	if index.Matrix() == nil {
		return storagefiles.ErrCorrupt
	}
	dimensions := index.Dimensions()
	length := index.Len()
	graphStats := index.Stats()
	if dimensions <= 0 || dimensions > limits.MaxDimensions || length < 0 || length > limits.MaxVectors {
		return storagefiles.ErrLimitExceeded
	}
	components, ok := format.CheckedMultiplyUint64(uint64(length), uint64(dimensions))
	if !ok {
		return storagefiles.ErrLimitExceeded
	}
	vectorBytes, ok := format.CheckedMultiplyUint64(components, 4)
	if !ok || vectorBytes > limits.MaxVectorBytes {
		return storagefiles.ErrLimitExceeded
	}
	matrixFileBytes, err := matrix.FileSize(length, dimensions)
	if err != nil || matrixFileBytes > limits.MaxFileBytes {
		return storagefiles.ErrLimitExceeded
	}
	directedLinks, ok := format.CheckedAddUint64(uint64(graphStats.Level0LinkCount), uint64(graphStats.UpperLinkCount))
	if !ok || directedLinks > limits.MaxGraphLinks {
		return storagefiles.ErrLimitExceeded
	}
	graphBytes, err := hnsw.GraphFileSize(graphStats)
	if err != nil || graphBytes > min(limits.MaxFileBytes, limits.MaxGraphBytes) {
		return storagefiles.ErrLimitExceeded
	}
	return nil
}

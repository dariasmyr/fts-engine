package storage

import (
	"context"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func (o *Operation) ReadSegment(
	ctx context.Context,
	ref generationformat.SegmentRef,
	config hnsw.Config,
) (*hnsw.Index, error) {
	path, err := o.existingObjectPath(ref)
	if err != nil {
		return nil, err
	}
	limits := o.settings.Limits
	vectorsData, err := readReferencedFileWithoutHash(
		filepath.Join(path, VectorsFileName),
		ref.Vectors,
		min(limits.MaxFileBytes, limits.MaxVectorBytes+matrix.FileOverhead),
	)
	if err != nil {
		return nil, err
	}
	vectors, metadata, err := matrix.Decode(ctx, vectorsData, limits.MatrixFormatConfig())
	if err != nil {
		return nil, MapFormatError(err)
	}
	if metadata.Size != ref.Vectors.Size || metadata.SHA256 != ref.Vectors.SHA256 {
		return nil, ErrCorrupt
	}
	if vectors == nil {
		return nil, ErrCorrupt
	}
	graphFileData, err := readReferencedFileWithoutHash(
		filepath.Join(path, GraphFileName),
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
		return nil, MapFormatError(err)
	}
	if graphMetadata.Size != ref.Graph.Size || graphMetadata.SHA256 != ref.Graph.SHA256 {
		return nil, ErrCorrupt
	}
	if err := ValidateSegmentLimits(index, limits); err != nil {
		return nil, err
	}
	return index, nil
}

// ValidateSegmentLimits applies external storage budgets to an immutable index.
func ValidateSegmentLimits(index *hnsw.Index, limits Limits) error {
	if index.Matrix() == nil {
		return ErrCorrupt
	}
	dimensions := index.Dimensions()
	length := index.Len()
	graphStats := index.Stats()
	if dimensions <= 0 || dimensions > limits.MaxDimensions || length < 0 || length > limits.MaxVectors {
		return ErrLimitExceeded
	}
	components, ok := format.CheckedMultiplyUint64(uint64(length), uint64(dimensions))
	if !ok {
		return ErrLimitExceeded
	}
	vectorBytes, ok := format.CheckedMultiplyUint64(components, 4)
	if !ok || vectorBytes > limits.MaxVectorBytes {
		return ErrLimitExceeded
	}
	matrixFileBytes, err := matrix.FileSize(length, dimensions)
	if err != nil || matrixFileBytes > limits.MaxFileBytes {
		return ErrLimitExceeded
	}
	directedLinks, ok := format.CheckedAddUint64(uint64(graphStats.Level0LinkCount), uint64(graphStats.UpperLinkCount))
	if !ok || directedLinks > limits.MaxGraphLinks {
		return ErrLimitExceeded
	}
	graphBytes, err := hnsw.GraphFileSize(graphStats)
	if err != nil || graphBytes > min(limits.MaxFileBytes, limits.MaxGraphBytes) {
		return ErrLimitExceeded
	}
	return nil
}

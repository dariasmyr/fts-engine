package storage

import (
	"context"
	"io"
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
	var binding hnsw.GraphBinding
	vectors, err := readFile(
		filepath.Join(path, VectorsFileName),
		ref.Vectors,
		min(limits.MaxFileBytes, limits.MaxVectorBytes+matrix.FileOverhead),
		func(reader io.Reader) (*matrix.Matrix, error) {
			vectors, metadata, err := matrix.Read(ctx, reader, ref.Vectors.Size, limits.MatrixFormatConfig())
			if err != nil {
				return nil, err
			}
			binding = hnsw.GraphBinding{Size: metadata.Size, SHA256: metadata.SHA256}
			if binding != hnsw.GraphBinding(ref.Vectors) {
				return nil, ErrCorrupt
			}
			return vectors, nil
		},
	)
	if err != nil {
		return nil, MapFormatError(err)
	}
	if vectors == nil {
		return nil, ErrCorrupt
	}
	graphLimit := min(limits.MaxFileBytes, limits.MaxGraphBytes)
	graphLimits := hnsw.DecodeLimits{
		MaxGraphBytes: graphLimit, MaxVectorBytes: limits.MaxVectorBytes, MaxLinks: limits.MaxGraphLinks,
		MaxDimensions: limits.MaxDimensions, MaxVectors: limits.MaxVectors,
	}
	index, err := readFile(
		filepath.Join(path, GraphFileName),
		ref.Graph,
		graphLimit,
		func(reader io.Reader) (*hnsw.Index, error) {
			index, metadata, err := hnsw.ReadGraphFrom(ctx, reader, ref.Graph.Size, vectors, binding, graphLimits, config)
			if err != nil {
				return nil, err
			}
			if metadata.GraphBinding != hnsw.GraphBinding(ref.Graph) {
				return nil, ErrCorrupt
			}
			return index, nil
		},
	)
	if err != nil {
		return nil, MapFormatError(err)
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

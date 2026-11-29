package segment

import (
	"context"
	"path/filepath"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/generationformat"
	"github.com/dariasmyr/fts-engine/v2/pkg/semanticpersist/internal/storage/internal/files"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

func (s Store) Open(
	ctx context.Context,
	ref generationformat.SegmentRef,
	config hnsw.Config,
) (*hnsw.Index, error) {
	if !ValidObjectID(ref.ObjectID) || ref.ObjectID != ObjectID(ref.Vectors, ref.Graph) {
		return nil, files.ErrCorrupt
	}
	path := s.layout.Segment(ref.ObjectID)
	if err := s.layout.EnsureContained(path); err != nil {
		return nil, err
	}
	if err := files.ValidateDirectory(path); err != nil {
		return nil, files.CorruptMissingReference(err)
	}
	vectorsData, err := files.ReadReferencedFileWithoutHash(filepath.Join(path, files.VectorsFileName), ref.Vectors, min(s.limits.MaxFileBytes, s.limits.MaxVectorBytes+matrix.MatrixFileOverhead))
	if err != nil {
		return nil, err
	}
	vectors, metadata, err := matrix.DecodeMatrixFile(ctx, vectorsData, s.limits.MatrixFormatConfig())
	if err != nil {
		return nil, files.MapFormatError(err)
	}
	if metadata.Size != ref.Vectors.Size || metadata.SHA256 != ref.Vectors.SHA256 {
		return nil, files.ErrCorrupt
	}
	if vectors == nil {
		return nil, files.ErrCorrupt
	}
	graphFileData, err := files.ReadReferencedFileWithoutHash(filepath.Join(path, files.GraphFileName), ref.Graph, min(s.limits.MaxFileBytes, s.limits.MaxGraphBytes))
	if err != nil {
		return nil, err
	}
	index, graphMetadata, err := hnsw.ReadGraph(
		ctx,
		graphFileData,
		vectors,
		graphBinding(ref.Vectors),
		hnsw.DecodeLimits{
			MaxGraphBytes:  min(s.limits.MaxFileBytes, s.limits.MaxGraphBytes),
			MaxVectorBytes: s.limits.MaxVectorBytes,
			MaxLinks:       s.limits.MaxGraphLinks,
			MaxDimensions:  s.limits.MaxDimensions,
			MaxVectors:     s.limits.MaxVectors,
		},
		config,
	)
	if err != nil {
		return nil, files.MapFormatError(err)
	}
	if graphMetadata.Size != ref.Graph.Size || graphMetadata.SHA256 != ref.Graph.SHA256 {
		return nil, files.ErrCorrupt
	}
	if err := ValidateLimits(index, s.limits); err != nil {
		return nil, err
	}
	return index, nil
}

func graphBinding(ref generationformat.FileRef) hnsw.GraphBinding {
	return hnsw.GraphBinding{Size: ref.Size, SHA256: ref.SHA256}
}

// ValidateLimits applies external storage budgets to an immutable index.
func ValidateLimits(index *hnsw.Index, limits files.Limits) error {
	if index.Matrix() == nil {
		return files.ErrCorrupt
	}
	dimensions := index.Dimensions()
	length := index.Len()
	graphStats := index.Stats()
	if dimensions <= 0 || dimensions > limits.MaxDimensions || length < 0 || length > limits.MaxVectors {
		return files.ErrLimitExceeded
	}
	components, ok := format.CheckedMultiplyUint64(uint64(length), uint64(dimensions))
	if !ok {
		return files.ErrLimitExceeded
	}
	vectorBytes, ok := format.CheckedMultiplyUint64(components, 4)
	if !ok || vectorBytes > limits.MaxVectorBytes {
		return files.ErrLimitExceeded
	}
	matrixFileBytes, err := matrix.MatrixFileSize(length, dimensions)
	if err != nil || matrixFileBytes > limits.MaxFileBytes {
		return files.ErrLimitExceeded
	}
	directedLinks, ok := format.CheckedAddUint64(uint64(graphStats.Level0LinkCount), uint64(graphStats.UpperLinkCount))
	if !ok || directedLinks > limits.MaxGraphLinks {
		return files.ErrLimitExceeded
	}
	graphBytes, err := hnsw.GraphFileSize(graphStats)
	if err != nil || graphBytes > min(limits.MaxFileBytes, limits.MaxGraphBytes) {
		return files.ErrLimitExceeded
	}
	return nil
}

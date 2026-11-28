package hnswformat

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw"
)

func WriteGraphFile(
	ctx context.Context,
	writer io.Writer,
	index *hnsw.Index,
	vectors FileRef,
) (FileMetadata, error) {
	metadata, err := index.WriteGraph(ctx, writer, graphBinding(vectors))
	if err != nil {
		return FileMetadata{}, mapGraphError(err)
	}
	return fileMetadata(metadata), nil
}

func OpenGraphFile(
	ctx context.Context,
	data []byte,
	vectors *vector.Matrix,
	vectorRef FileRef,
	limits Config,
	indexConfig hnsw.Config,
) (*hnsw.Index, FileMetadata, error) {
	index, metadata, err := hnsw.ReadGraph(
		ctx,
		data,
		vectors,
		graphBinding(vectorRef),
		hnsw.DecodeLimits{
			MaxGraphBytes:  min(limits.MaxFileBytes, limits.MaxGraphBytes),
			MaxVectorBytes: limits.MaxVectorBytes,
			MaxLinks:       limits.MaxGraphLinks,
			MaxDimensions:  limits.MaxDimensions,
			MaxVectors:     limits.MaxVectors,
		},
		indexConfig,
	)
	if err != nil {
		return nil, FileMetadata{}, mapGraphError(err)
	}
	return index, fileMetadata(metadata), nil
}

// GraphFileSize returns the encoded graph file size for HNSW graph stats.
func GraphFileSize(stats hnsw.Stats) (uint64, error) {
	size, err := hnsw.GraphFileSize(stats)
	return size, mapGraphError(err)
}

func graphBinding(ref FileRef) hnsw.GraphBinding {
	return hnsw.GraphBinding{Size: ref.Size, SHA256: ref.SHA256}
}

func fileMetadata(metadata hnsw.GraphMetadata) FileMetadata {
	return FileMetadata{
		FileRef: FileRef{Size: metadata.Size, SHA256: metadata.SHA256},
		CRC32:   metadata.CRC32,
	}
}

func mapGraphError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, hnsw.ErrCorruptGraph):
		return fmt.Errorf("%w: %v", ErrCorrupt, err)
	case errors.Is(err, hnsw.ErrUnsupportedGraphVersion):
		return fmt.Errorf("%w: %v", ErrUnsupportedVersion, err)
	case errors.Is(err, hnsw.ErrGraphLimitExceeded):
		return fmt.Errorf("%w: %v", ErrLimitExceeded, err)
	default:
		return err
	}
}

package hnswformat

import (
	"context"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnswgraph"
)

const maxPersistedHNSWLevel = 63

func WriteGraphFile(
	ctx context.Context,
	writer io.Writer,
	graph *hnswgraph.Graph,
	vectors FileRef,
) (FileMetadata, error) {
	if ctx == nil {
		return FileMetadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return FileMetadata{}, err
	}
	if writer == nil || graph == nil || !vectors.Valid() {
		return FileMetadata{}, ErrCorrupt
	}

	metadata, err := encodeGraphValues(
		contextWriter{ctx: ctx, writer: writer},
		graph,
		vectors,
	)
	if err != nil {
		return FileMetadata{}, err
	}
	return metadata, nil
}

func OpenGraphFile(
	ctx context.Context,
	data []byte,
	vectors *vector.Matrix,
	vectorRef FileRef,
	limits Config,
) (*hnswgraph.Graph, FileMetadata, error) {
	if ctx == nil {
		return nil, FileMetadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, FileMetadata{}, err
	}
	if vectors == nil || !vectorRef.Valid() {
		return nil, FileMetadata{}, ErrCorrupt
	}

	record, metadata, err := decodeGraph(ctx, data, graphDecodeConfig{
		MaxGraphBytes: min(limits.MaxFileBytes, limits.MaxGraphBytes),
		MaxVectors:    uint64(limits.MaxVectors),
		MaxLinks:      limits.MaxGraphLinks,
		MaxDimensions: uint64(limits.MaxDimensions),
		MaxLevel:      maxPersistedHNSWLevel,
	})
	if err != nil {
		return nil, FileMetadata{}, err
	}
	if record.Vectors.Size != vectorRef.Size || record.Vectors.SHA256 != vectorRef.SHA256 {
		return nil, FileMetadata{}, ErrCorrupt
	}

	graph, err := validateGraphRecord(ctx, record, vectors, limits)
	if err != nil {
		return nil, FileMetadata{}, err
	}
	return graph, metadata, nil
}

// GraphFileSize returns the encoded graph file size for HNSW graph stats.
func GraphFileSize(stats hnswgraph.Stats) (uint64, error) {
	if stats.NodeCount < 0 || stats.Level0LinkCount < 0 || stats.UpperLayerNodeCount < 0 || stats.UpperLinkCount < 0 {
		return 0, ErrCorrupt
	}
	return encodedGraphSizeFromCounts(
		uint64(stats.NodeCount),
		uint64(stats.Level0LinkCount),
		uint64(stats.UpperLayerNodeCount),
		uint64(stats.UpperLinkCount),
	)
}

func validateGraphRecord(
	ctx context.Context,
	record graphRecord,
	vectors *vector.Matrix,
	limits Config,
) (*hnswgraph.Graph, error) {
	if ctx == nil {
		return nil, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	spec, err := vector.NewSpec(int(record.Dimensions), vector.Metric(record.Metric))
	if err != nil || spec.Normalization() != vector.Normalization(record.Normalization) {
		return nil, ErrCorrupt
	}
	nodes := len(record.Levels)
	if vectors == nil || vectors.Len() != nodes || vectors.Spec() != spec {
		return nil, ErrCorrupt
	}
	components, ok := format.CheckedMultiplyUint64(uint64(nodes), uint64(record.Dimensions))
	if !ok {
		return nil, ErrLimitExceeded
	}
	vectorBytes, ok := format.CheckedMultiplyUint64(components, 4)
	if !ok || vectorBytes > limits.MaxVectorBytes {
		return nil, ErrLimitExceeded
	}
	graph, err := newGraphFromRecord(ctx, record)
	if err != nil {
		if contextErr := ctx.Err(); contextErr != nil {
			return nil, contextErr
		}
		return nil, err
	}
	return graph, nil
}

func newGraphFromRecord(ctx context.Context, record graphRecord) (*hnswgraph.Graph, error) {
	if uint64(record.Build.MaxNeighbors) > uint64(math.MaxInt) ||
		uint64(record.Build.LevelZeroMaxNeighbors) > uint64(math.MaxInt) ||
		uint64(record.Build.EfConstruction) > uint64(math.MaxInt) {
		return nil, ErrLimitExceeded
	}
	spec, err := vector.NewSpec(int(record.Dimensions), vector.Metric(record.Metric))
	if err != nil || spec.Normalization() != vector.Normalization(record.Normalization) {
		return nil, ErrCorrupt
	}
	graph, err := hnswgraph.New(
		ctx,
		spec,
		hnswgraph.BuildInfo{
			BuildVersion:          record.Build.BuildVersion,
			LevelGeneratorVersion: record.Build.LevelGeneratorVersion,
			MaxNeighbors:          int(record.Build.MaxNeighbors),
			LevelZeroMaxNeighbors: int(record.Build.LevelZeroMaxNeighbors),
			EfConstruction:        int(record.Build.EfConstruction),
			Seed:                  record.Build.Seed,
		},
		record.Entry,
		record.HasEntry,
		record.Levels,
		record.Level0Offsets,
		record.Level0Links,
		record.UpperNodeOffsets,
		record.UpperLinkOffsets,
		record.UpperLinks,
	)
	if err != nil || graph.MaxLevel() != record.MaxLevel {
		return nil, ErrCorrupt
	}
	return graph, nil
}

type contextWriter struct {
	ctx    context.Context
	writer io.Writer
}

func (w contextWriter) Write(data []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	return w.writer.Write(data)
}

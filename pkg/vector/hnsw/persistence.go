package hnsw

import (
	"context"
	"errors"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

const maxPersistedHNSWLevel = 63

var (
	ErrCorruptGraph            = errors.New("vector/hnsw: corrupt graph data")
	ErrUnsupportedGraphVersion = errors.New("vector/hnsw: unsupported graph version")
	ErrGraphLimitExceeded      = errors.New("vector/hnsw: graph limit exceeded")
)

// GraphBinding identifies the vector file associated with a persisted graph.
type GraphBinding struct {
	Size   uint64
	SHA256 [32]byte
}

// Valid reports whether the binding identifies non-empty persisted data.
func (b GraphBinding) Valid() bool {
	return b.Size > 0 && b.SHA256 != [32]byte{}
}

// GraphMetadata describes one encoded graph file.
type GraphMetadata struct {
	GraphBinding
	CRC32 uint32
}

// DecodeLimits bounds resources used while decoding a graph.
type DecodeLimits struct {
	MaxGraphBytes  uint64
	MaxVectorBytes uint64
	MaxLinks       uint64
	MaxDimensions  int
	MaxVectors     int
}

// WriteGraph writes the index graph in the stable HNSW graph format.
func (i *Index) WriteGraph(
	ctx context.Context,
	writer io.Writer,
	vectors GraphBinding,
) (GraphMetadata, error) {
	if ctx == nil {
		return GraphMetadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return GraphMetadata{}, err
	}
	if i == nil || writer == nil || !vectors.Valid() {
		return GraphMetadata{}, ErrCorruptGraph
	}
	return encodeGraphValues(
		contextWriter{ctx: ctx, writer: writer},
		graphValuesFromIndex(i),
		vectors,
	)
}

// ReadGraph decodes and validates a persisted graph and returns its index.
func ReadGraph(
	ctx context.Context,
	data []byte,
	vectors *vector.Matrix,
	binding GraphBinding,
	limits DecodeLimits,
	config Config,
) (*Index, GraphMetadata, error) {
	if ctx == nil {
		return nil, GraphMetadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, GraphMetadata{}, err
	}
	if vectors == nil || !binding.Valid() {
		return nil, GraphMetadata{}, ErrCorruptGraph
	}
	if limits.MaxGraphBytes == 0 || limits.MaxVectorBytes == 0 || limits.MaxLinks == 0 ||
		limits.MaxDimensions <= 0 || limits.MaxVectors <= 0 {
		return nil, GraphMetadata{}, ErrGraphLimitExceeded
	}

	record, metadata, err := decodeGraph(ctx, data, graphDecodeConfig{
		MaxGraphBytes: limits.MaxGraphBytes,
		MaxVectors:    uint64(limits.MaxVectors),
		MaxLinks:      limits.MaxLinks,
		MaxDimensions: uint64(limits.MaxDimensions),
		MaxLevel:      maxPersistedHNSWLevel,
	})
	if err != nil {
		return nil, GraphMetadata{}, err
	}
	if record.Vectors != binding {
		return nil, GraphMetadata{}, ErrCorruptGraph
	}
	spec, err := vector.NewSpec(int(record.Dimensions), vector.Metric(record.Metric))
	if err != nil || spec.Normalization() != vector.Normalization(record.Normalization) ||
		vectors.Len() != len(record.Levels) || vectors.Spec() != spec {
		return nil, GraphMetadata{}, ErrCorruptGraph
	}
	components, ok := format.CheckedMultiplyUint64(uint64(len(record.Levels)), uint64(record.Dimensions))
	if !ok {
		return nil, GraphMetadata{}, ErrGraphLimitExceeded
	}
	vectorBytes, ok := format.CheckedMultiplyUint64(components, 4)
	if !ok || vectorBytes > limits.MaxVectorBytes {
		return nil, GraphMetadata{}, ErrGraphLimitExceeded
	}
	build, err := buildInfoFromRecord(record)
	if err != nil {
		return nil, GraphMetadata{}, err
	}
	index, err := restore(
		ctx,
		build,
		record.Entry,
		record.HasEntry,
		record.Levels,
		record.Level0Offsets,
		record.Level0Links,
		record.UpperNodeOffsets,
		record.UpperLinkOffsets,
		record.UpperLinks,
		vectors,
		config,
	)
	if err != nil || index.graph.MaxLevel() != record.MaxLevel {
		return nil, GraphMetadata{}, ErrCorruptGraph
	}
	return index, metadata, nil
}

// GraphFileSize returns the encoded graph file size for graph stats.
func GraphFileSize(stats Stats) (uint64, error) {
	if stats.NodeCount < 0 || stats.Level0LinkCount < 0 ||
		stats.UpperLayerNodeCount < 0 || stats.UpperLinkCount < 0 {
		return 0, ErrCorruptGraph
	}
	return encodedGraphSizeFromCounts(
		uint64(stats.NodeCount),
		uint64(stats.Level0LinkCount),
		uint64(stats.UpperLayerNodeCount),
		uint64(stats.UpperLinkCount),
	)
}

func buildInfoFromRecord(record graphRecord) (BuildInfo, error) {
	if uint64(record.Build.MaxNeighbors) > uint64(math.MaxInt) ||
		uint64(record.Build.LevelZeroMaxNeighbors) > uint64(math.MaxInt) ||
		uint64(record.Build.EfConstruction) > uint64(math.MaxInt) {
		return BuildInfo{}, ErrGraphLimitExceeded
	}
	return BuildInfo{
		BuildVersion:          record.Build.BuildVersion,
		LevelGeneratorVersion: record.Build.LevelGeneratorVersion,
		MaxNeighbors:          int(record.Build.MaxNeighbors),
		LevelZeroMaxNeighbors: int(record.Build.LevelZeroMaxNeighbors),
		EfConstruction:        int(record.Build.EfConstruction),
		Seed:                  record.Build.Seed,
	}, nil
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

func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := writer.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 || n > len(data) {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

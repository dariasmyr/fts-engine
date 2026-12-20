package hnsw

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw/internal/graphcodec"
)

const maxPersistedHNSWLevel = 63

var (
	ErrCorruptGraph            = graphcodec.ErrCorrupt
	ErrUnsupportedGraphVersion = graphcodec.ErrUnsupportedVersion
	ErrGraphLimitExceeded      = graphcodec.ErrLimitExceeded
)

// FileRef identifies an encoded file by its size and SHA-256.
type FileRef = binio.FileRef

// GraphMetadata describes one encoded graph file.
type GraphMetadata struct {
	FileRef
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

// DecodeGraph decodes and validates a persisted graph and returns its index.
func DecodeGraph(
	ctx context.Context,
	data []byte,
	vectors vector.Matrix,
	binding FileRef,
	limits DecodeLimits,
	config Config,
) (*Index, GraphMetadata, error) {
	return ReadGraph(ctx, bytes.NewReader(data), uint64(len(data)), vectors, binding, limits, config)
}

// ReadGraph decodes and validates a complete persisted graph. Size includes
// its CRC footer. The reader must reach EOF at that length and is not closed.
// ErrInvalidConfig identifies invalid caller settings or a build configuration
// that differs from the one recorded in the graph.
func ReadGraph(
	ctx context.Context,
	reader io.Reader,
	size uint64,
	vectors vector.Matrix,
	binding FileRef,
	limits DecodeLimits,
	config Config,
) (*Index, GraphMetadata, error) {
	if ctx == nil {
		return nil, GraphMetadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return nil, GraphMetadata{}, err
	}
	if err := config.Validate(); err != nil {
		return nil, GraphMetadata{}, err
	}
	if vectors == nil {
		return nil, GraphMetadata{}, fmt.Errorf("%w: nil matrix", ErrInvalidSource)
	}
	if !binding.Valid() {
		return nil, GraphMetadata{}, fmt.Errorf("%w: invalid vector binding", ErrCorruptGraph)
	}
	if limits.MaxGraphBytes == 0 || limits.MaxVectorBytes == 0 || limits.MaxLinks == 0 ||
		limits.MaxDimensions <= 0 || limits.MaxVectors <= 0 {
		return nil, GraphMetadata{}, fmt.Errorf("%w: limits must be positive: %+v", ErrGraphLimitExceeded, limits)
	}

	record, metadata, err := graphcodec.ReadFrom(ctx, reader, size, graphcodec.Limits{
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
		return nil, GraphMetadata{}, fmt.Errorf("%w: vector binding mismatch", ErrCorruptGraph)
	}
	spec, err := vector.NewSpec(int(record.Dimensions))
	if err != nil {
		return nil, GraphMetadata{}, fmt.Errorf("%w: %w", ErrCorruptGraph, err)
	}
	if vectors.Len() != len(record.Levels) || vectors.Spec() != spec {
		return nil, GraphMetadata{}, fmt.Errorf("%w: matrix %d x %d, graph %d x %d",
			ErrCorruptGraph, vectors.Len(), vectors.Spec().Dimensions(), len(record.Levels), record.Dimensions)
	}
	components, ok := binio.CheckedMultiplyUint64(uint64(len(record.Levels)), uint64(record.Dimensions))
	if !ok {
		return nil, GraphMetadata{}, fmt.Errorf("%w: component count overflows for %d x %d", ErrGraphLimitExceeded, len(record.Levels), record.Dimensions)
	}
	vectorBytes, ok := binio.CheckedMultiplyUint64(components, 4)
	if !ok {
		return nil, GraphMetadata{}, fmt.Errorf("%w: byte count overflows for %d components", ErrGraphLimitExceeded, components)
	}
	if vectorBytes > limits.MaxVectorBytes {
		return nil, GraphMetadata{}, fmt.Errorf("%w: bytes=%d, MaxVectorBytes=%d", ErrGraphLimitExceeded, vectorBytes, limits.MaxVectorBytes)
	}
	build, err := buildInfoFromWire(record.Build)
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
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrInvalidConfig) || errors.Is(err, ErrUnsupportedGraphVersion) {
		return nil, GraphMetadata{}, err
	}
	if err != nil {
		return nil, GraphMetadata{}, fmt.Errorf("%w: %w", ErrCorruptGraph, err)
	}
	if index.graph.MaxLevel() != record.MaxLevel {
		return nil, GraphMetadata{}, fmt.Errorf("%w: MaxLevel=%d, expected %d", ErrCorruptGraph, record.MaxLevel, index.graph.MaxLevel())
	}
	return index, GraphMetadata{FileRef: metadata.FileRef, CRC32: metadata.CRC32}, nil
}

// GraphFileSize returns the encoded graph file size for graph stats.
func GraphFileSize(stats Stats) (uint64, error) {
	if stats.NodeCount < 0 || stats.Level0LinkCount < 0 ||
		stats.UpperLayerNodeCount < 0 || stats.UpperLinkCount < 0 {
		return 0, ErrCorruptGraph
	}
	return graphcodec.FileSize(
		uint64(stats.NodeCount),
		uint64(stats.Level0LinkCount),
		uint64(stats.UpperLayerNodeCount),
		uint64(stats.UpperLinkCount),
	)
}

func buildInfoFromWire(build graphcodec.BuildInfo) (BuildInfo, error) {
	if uint64(build.MaxNeighbors) > uint64(math.MaxInt) ||
		uint64(build.LevelZeroMaxNeighbors) > uint64(math.MaxInt) ||
		uint64(build.EfConstruction) > uint64(math.MaxInt) {
		return BuildInfo{}, ErrGraphLimitExceeded
	}
	return BuildInfo{
		BuildVersion:          build.BuildVersion,
		LevelGeneratorVersion: build.LevelGeneratorVersion,
		MaxNeighbors:          int(build.MaxNeighbors),
		LevelZeroMaxNeighbors: int(build.LevelZeroMaxNeighbors),
		EfConstruction:        int(build.EfConstruction),
		Seed:                  build.Seed,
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

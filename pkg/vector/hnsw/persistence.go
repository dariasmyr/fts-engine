package hnsw

import (
	"context"
	"errors"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/hnsw/internal/graph"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector/matrix"
)

const maxPersistedHNSWLevel = 63

var (
	ErrCorruptGraph            = graph.ErrCorrupt
	ErrUnsupportedGraphVersion = graph.ErrUnsupportedVersion
	ErrGraphLimitExceeded      = graph.ErrLimitExceeded
)

// GraphBinding identifies the vector file associated with a persisted graph.
type GraphBinding struct {
	Size   uint64
	SHA256 [32]byte
}

// Valid reports whether the binding identifies non-empty persisted data.
func (b GraphBinding) Valid() bool {
	return format.FileRef(b).Valid()
}

// GraphMetadata describes one encoded graph file.
type GraphMetadata struct {
	GraphBinding
	CRC32 uint32
}

type graphFileIdentity struct {
	vectors GraphBinding
	file    GraphBinding
}

// MatchesGraphFile reports whether a successful decode or encode established
// the graph file identity for this exact vector-file binding. The caller must
// independently check that vectors identifies the matrix being persisted.
func (i *Index) MatchesGraphFile(vectors, file GraphBinding) bool {
	if i == nil || file.Size == 0 {
		return false
	}
	want := graphFileIdentity{vectors: vectors, file: file}
	if i.decodedGraph == want {
		return true
	}
	encoded := i.encodedGraph.Load()
	return encoded != nil && *encoded == want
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
	metadata, err := graph.Write(
		contextWriter{ctx: ctx, writer: writer},
		i.graph,
		format.FileRef(vectors),
	)
	file := GraphBinding(metadata.FileRef)
	if err == nil {
		ref := graphFileIdentity{vectors: vectors, file: file}
		if last := i.encodedGraph.Load(); ref != i.decodedGraph && (last == nil || *last != ref) {
			i.encodedGraph.Store(&ref)
		}
	}
	return GraphMetadata{GraphBinding: file, CRC32: metadata.CRC32}, err
}

// ReadGraph decodes and validates a persisted graph and returns its index.
func ReadGraph(
	ctx context.Context,
	data []byte,
	vectors *matrix.Matrix,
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

	record, metadata, err := graph.Read(ctx, data, graph.Limits{
		MaxGraphBytes: limits.MaxGraphBytes,
		MaxVectors:    uint64(limits.MaxVectors),
		MaxLinks:      limits.MaxLinks,
		MaxDimensions: uint64(limits.MaxDimensions),
		MaxLevel:      maxPersistedHNSWLevel,
	})
	if err != nil {
		return nil, GraphMetadata{}, err
	}
	if record.Vectors != format.FileRef(binding) {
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
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, GraphMetadata{}, err
	}
	if err != nil || index.graph.MaxLevel() != record.MaxLevel {
		return nil, GraphMetadata{}, ErrCorruptGraph
	}
	file := GraphBinding(metadata.FileRef)
	index.decodedGraph = graphFileIdentity{vectors: binding, file: file}
	return index, GraphMetadata{GraphBinding: file, CRC32: metadata.CRC32}, nil
}

// GraphFileSize returns the encoded graph file size for graph stats.
func GraphFileSize(stats Stats) (uint64, error) {
	if stats.NodeCount < 0 || stats.Level0LinkCount < 0 ||
		stats.UpperLayerNodeCount < 0 || stats.UpperLinkCount < 0 {
		return 0, ErrCorruptGraph
	}
	return graph.FileSize(
		uint64(stats.NodeCount),
		uint64(stats.Level0LinkCount),
		uint64(stats.UpperLayerNodeCount),
		uint64(stats.UpperLinkCount),
	)
}

func buildInfoFromWire(build graph.BuildInfo) (BuildInfo, error) {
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

package hnsw

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/pkg/vector"
)

const (
	graphMagic      = "VHNG"
	graphVersion    = uint16(2)
	graphHeaderSize = 128
	graphFooterSize = 4
	maxReadBuffer   = 64 << 10
)

type graphBuildInfo struct {
	BuildVersion          uint32
	LevelGeneratorVersion uint32
	MaxNeighbors          uint32
	LevelZeroMaxNeighbors uint32
	EfConstruction        uint32
	Seed                  uint64
}

type graphRecord struct {
	Dimensions    uint32
	Metric        uint8
	Normalization uint8

	HasEntry bool
	Entry    uint32
	MaxLevel uint8

	Build   graphBuildInfo
	Vectors GraphBinding

	Levels           []uint8
	Level0Offsets    []uint32
	Level0Links      []uint32
	UpperNodeOffsets []uint32
	UpperLinkOffsets []uint32
	UpperLinks       []uint32
}

type graphDecodeConfig struct {
	MaxGraphBytes uint64
	MaxVectors    uint64
	MaxLinks      uint64
	MaxDimensions uint64
	MaxLevel      uint64
}

type uint8Values interface {
	Len() int
	CopyTo(dst []uint8, offset int) int
}

type uint32Values interface {
	Len() int
	CopyTo(dst []uint32, offset int) int
}

type graphValues struct {
	spec             vector.Spec
	build            BuildInfo
	entry            uint32
	hasEntry         bool
	maxLevel         uint8
	levels           uint8Values
	level0Offsets    uint32Values
	level0Neighbors  uint32Values
	upperNodeOffsets uint32Values
	upperLinkOffsets uint32Values
	upperNeighbors   uint32Values
}

type uint8Slice []uint8

func (v uint8Slice) Len() int                           { return len(v) }
func (v uint8Slice) CopyTo(dst []uint8, offset int) int { return copy(dst, v[offset:]) }

type uint32Slice []uint32

func (v uint32Slice) Len() int                            { return len(v) }
func (v uint32Slice) CopyTo(dst []uint32, offset int) int { return copy(dst, v[offset:]) }

func encodeGraph(writer io.Writer, decoded graphRecord) (GraphMetadata, error) {
	if len(decoded.Levels) == 0 {
		decoded.MaxLevel = 0xff
	}
	graph, err := graphValuesFromRecord(decoded)
	if err != nil {
		return GraphMetadata{}, err
	}
	return encodeGraphValues(writer, graph, decoded.Vectors)
}

func encodeGraphValues(writer io.Writer, graph graphValues, vectors GraphBinding) (GraphMetadata, error) {
	if writer == nil || !vectors.Valid() {
		return GraphMetadata{}, ErrCorruptGraph
	}
	spec := graph.spec
	build := graph.build
	entry, hasEntry := graph.entry, graph.hasEntry
	levels := graph.levels
	level0Offsets := graph.level0Offsets
	level0Neighbors := graph.level0Neighbors
	upperNodeOffsets := graph.upperNodeOffsets
	upperLinkOffsets := graph.upperLinkOffsets
	upperNeighbors := graph.upperNeighbors
	if spec.Dimensions() <= 0 || uint64(levels.Len()) >= math.MaxUint32 ||
		uint64(level0Neighbors.Len()) >= math.MaxUint32 ||
		uint64(upperLinkOffsets.Len()-1) >= math.MaxUint32 || uint64(upperNeighbors.Len()) >= math.MaxUint32 {
		return GraphMetadata{}, ErrCorruptGraph
	}
	fileSize, err := encodedGraphSizeFromCounts(
		uint64(levels.Len()),
		uint64(level0Neighbors.Len()),
		uint64(upperLinkOffsets.Len()-1),
		uint64(upperNeighbors.Len()),
	)
	if err != nil {
		return GraphMetadata{}, err
	}
	graphSectionBytes := fileSize - graphHeaderSize - graphFooterSize

	header := make([]byte, graphHeaderSize)
	copy(header[:4], graphMagic)
	binary.LittleEndian.PutUint16(header[4:6], graphVersion)
	binary.LittleEndian.PutUint16(header[6:8], graphHeaderSize)
	binary.LittleEndian.PutUint32(header[8:12], uint32(spec.Dimensions()))
	header[12], header[13] = uint8(spec.Metric()), uint8(spec.Normalization())
	if hasEntry {
		header[14] = 1
	}
	binary.LittleEndian.PutUint32(header[16:20], uint32(levels.Len()))
	binary.LittleEndian.PutUint32(header[20:24], entry)
	putBuildInfo(header[24:52], graphBuildInfo{
		BuildVersion:          build.BuildVersion,
		LevelGeneratorVersion: build.LevelGeneratorVersion,
		MaxNeighbors:          uint32(build.MaxNeighbors),
		LevelZeroMaxNeighbors: uint32(build.LevelZeroMaxNeighbors),
		EfConstruction:        uint32(build.EfConstruction),
		Seed:                  build.Seed,
	})
	binary.LittleEndian.PutUint64(header[56:64], vectors.Size)
	copy(header[64:96], vectors.SHA256[:])
	binary.LittleEndian.PutUint32(header[96:100], uint32(level0Neighbors.Len()))
	binary.LittleEndian.PutUint32(header[100:104], uint32(upperLinkOffsets.Len()-1))
	binary.LittleEndian.PutUint32(header[104:108], uint32(upperNeighbors.Len()))
	header[108] = graph.maxLevel
	binary.LittleEndian.PutUint64(header[112:120], graphSectionBytes)
	binary.LittleEndian.PutUint64(header[120:128], fileSize)

	crc, identity := crc32.NewIEEE(), sha256.New()
	body := io.MultiWriter(writer, crc, identity)
	if err := format.WriteAll(body, header); err != nil {
		return GraphMetadata{}, fmt.Errorf("vector/hnsw: write graph header: %w", err)
	}
	buffer := make([]byte, 64<<10)
	var wordBuffer [1024]uint32
	if err := writeUint8s(body, levels, buffer); err != nil {
		return GraphMetadata{}, fmt.Errorf("vector/hnsw: write node levels: %w", err)
	}
	if padding := int(aligned4(uint64(levels.Len()))) - levels.Len(); padding != 0 {
		if err := format.WriteAll(body, make([]byte, padding)); err != nil {
			return GraphMetadata{}, fmt.Errorf("vector/hnsw: write level padding: %w", err)
		}
	}

	for _, section := range []uint32Values{
		level0Offsets,
		level0Neighbors,
		upperNodeOffsets,
		upperLinkOffsets,
		upperNeighbors,
	} {
		if err := writeUint32s(body, section, buffer, wordBuffer[:]); err != nil {
			return GraphMetadata{}, fmt.Errorf("vector/hnsw: write graph data: %w", err)
		}
	}

	checksum := crc.Sum32()
	var footer [graphFooterSize]byte
	binary.LittleEndian.PutUint32(footer[:], checksum)
	if err := format.WriteAll(io.MultiWriter(writer, identity), footer[:]); err != nil {
		return GraphMetadata{}, fmt.Errorf("vector/hnsw: write graph checksum: %w", err)
	}
	var digest [sha256.Size]byte
	copy(digest[:], identity.Sum(nil))
	return GraphMetadata{GraphBinding: GraphBinding{Size: fileSize, SHA256: digest}, CRC32: checksum}, nil
}

func graphValuesFromIndex(index *Index) graphValues {
	graph := index.graph
	entry, hasEntry := graph.Entry()
	return graphValues{
		spec:             graph.Spec(),
		build:            buildInfoFromInternal(graph.BuildInfo()),
		entry:            entry,
		hasEntry:         hasEntry,
		maxLevel:         graph.MaxLevel(),
		levels:           graph.Levels(),
		level0Offsets:    graph.Level0Offsets(),
		level0Neighbors:  graph.Level0Neighbors(),
		upperNodeOffsets: graph.UpperNodeOffsets(),
		upperLinkOffsets: graph.UpperLinkOffsets(),
		upperNeighbors:   graph.UpperNeighbors(),
	}
}

func graphValuesFromRecord(record graphRecord) (graphValues, error) {
	spec, err := vector.NewSpec(int(record.Dimensions), vector.Metric(record.Metric))
	if err != nil || spec.Normalization() != vector.Normalization(record.Normalization) {
		return graphValues{}, ErrCorruptGraph
	}
	build, err := buildInfoFromRecord(record)
	if err != nil {
		return graphValues{}, err
	}
	return graphValues{
		spec:             spec,
		build:            build,
		entry:            record.Entry,
		hasEntry:         record.HasEntry,
		maxLevel:         record.MaxLevel,
		levels:           uint8Slice(record.Levels),
		level0Offsets:    uint32Slice(record.Level0Offsets),
		level0Neighbors:  uint32Slice(record.Level0Links),
		upperNodeOffsets: uint32Slice(record.UpperNodeOffsets),
		upperLinkOffsets: uint32Slice(record.UpperLinkOffsets),
		upperNeighbors:   uint32Slice(record.UpperLinks),
	}, nil
}

func decodeGraph(ctx context.Context, data []byte, limits graphDecodeConfig) (graphRecord, GraphMetadata, error) {
	if ctx == nil {
		return graphRecord{}, GraphMetadata{}, vector.ErrNilContext
	}
	if err := ctx.Err(); err != nil {
		return graphRecord{}, GraphMetadata{}, err
	}
	if limits.MaxGraphBytes == 0 || limits.MaxVectors == 0 || limits.MaxLinks == 0 ||
		limits.MaxDimensions == 0 || limits.MaxLevel == 0 {
		return graphRecord{}, GraphMetadata{}, ErrGraphLimitExceeded
	}
	if uint64(len(data)) > limits.MaxGraphBytes {
		return graphRecord{}, GraphMetadata{}, ErrGraphLimitExceeded
	}
	if len(data) < graphHeaderSize+graphFooterSize || string(data[:4]) != graphMagic {
		return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
	}
	if binary.LittleEndian.Uint16(data[4:6]) != graphVersion {
		return graphRecord{}, GraphMetadata{}, ErrUnsupportedGraphVersion
	}
	if binary.LittleEndian.Uint16(data[6:8]) != graphHeaderSize || data[15] != 0 || !zero(data[52:56]) || !zero(data[109:112]) {
		return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
	}

	checksum := binary.LittleEndian.Uint32(data[len(data)-graphFooterSize:])
	crc, identity := crc32.NewIEEE(), sha256.New()
	for offset := 0; offset < len(data); offset += maxReadBuffer {
		if err := ctx.Err(); err != nil {
			return graphRecord{}, GraphMetadata{}, err
		}
		end := min(offset+maxReadBuffer, len(data))
		_, _ = identity.Write(data[offset:end])
		if offset < len(data)-graphFooterSize {
			_, _ = crc.Write(data[offset:min(end, len(data)-graphFooterSize)])
		}
	}
	if checksum != crc.Sum32() {
		return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
	}

	decoded := graphRecord{
		Dimensions:    binary.LittleEndian.Uint32(data[8:12]),
		Metric:        data[12],
		Normalization: data[13],
		HasEntry:      data[14] == 1,
		Entry:         binary.LittleEndian.Uint32(data[20:24]),
		Build:         getBuildInfo(data[24:52]),
		Vectors:       GraphBinding{Size: binary.LittleEndian.Uint64(data[56:64])},
		MaxLevel:      data[108],
	}
	copy(decoded.Vectors.SHA256[:], data[64:96])
	if data[14] > 1 || !decoded.Vectors.Valid() {
		return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
	}

	nodes := uint64(binary.LittleEndian.Uint32(data[16:20]))
	level0 := uint64(binary.LittleEndian.Uint32(data[96:100]))
	placements := uint64(binary.LittleEndian.Uint32(data[100:104]))
	upper := uint64(binary.LittleEndian.Uint32(data[104:108]))
	if nodes > limits.MaxVectors || decoded.Dimensions == 0 || uint64(decoded.Dimensions) > limits.MaxDimensions ||
		level0 > limits.MaxLinks || upper > limits.MaxLinks || level0+upper > limits.MaxLinks {
		return graphRecord{}, GraphMetadata{}, ErrGraphLimitExceeded
	}
	if nodes == 0 {
		if decoded.HasEntry || decoded.Entry != 0 || decoded.MaxLevel != 0xff {
			return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
		}
	} else if !decoded.HasEntry || uint64(decoded.Entry) >= nodes || uint64(decoded.MaxLevel) > limits.MaxLevel {
		return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
	}

	graphSectionBytes, ok := encodedGraphSectionSize(nodes, level0, placements, upper)
	if !ok || binary.LittleEndian.Uint64(data[112:120]) != graphSectionBytes ||
		binary.LittleEndian.Uint64(data[120:128]) != uint64(len(data)) {
		return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
	}
	if uint64(len(data)) != graphHeaderSize+graphSectionBytes+graphFooterSize {
		return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
	}

	decoded.Levels = make([]uint8, int(nodes))
	decoded.Level0Offsets = make([]uint32, int(nodes)+1)
	decoded.Level0Links = make([]uint32, int(level0))
	decoded.UpperNodeOffsets = make([]uint32, int(nodes)+1)
	decoded.UpperLinkOffsets = make([]uint32, int(placements)+1)
	decoded.UpperLinks = make([]uint32, int(upper))

	offset := graphHeaderSize
	copy(decoded.Levels, data[offset:offset+int(nodes)])
	offset += int(aligned4(nodes))
	if !zero(data[graphHeaderSize+int(nodes) : offset]) {
		return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
	}
	var err error
	for _, section := range []*[]uint32{
		&decoded.Level0Offsets,
		&decoded.Level0Links,
		&decoded.UpperNodeOffsets,
		&decoded.UpperLinkOffsets,
		&decoded.UpperLinks,
	} {
		offset, err = readUint32s(data, offset, *section)
		if err != nil {
			return graphRecord{}, GraphMetadata{}, err
		}
	}
	if offset != len(data)-graphFooterSize {
		return graphRecord{}, GraphMetadata{}, ErrCorruptGraph
	}

	var digest [sha256.Size]byte
	copy(digest[:], identity.Sum(nil))
	return decoded, GraphMetadata{
		GraphBinding: GraphBinding{Size: uint64(len(data)), SHA256: digest},
		CRC32:        checksum,
	}, nil
}

func encodedGraphSize(record graphRecord) (uint64, error) {
	if len(record.UpperLinkOffsets) == 0 {
		return 0, ErrCorruptGraph
	}
	return encodedGraphSizeFromCounts(
		uint64(len(record.Levels)),
		uint64(len(record.Level0Links)),
		uint64(len(record.UpperLinkOffsets)-1),
		uint64(len(record.UpperLinks)),
	)
}

func encodedGraphSizeFromCounts(nodes, level0, placements, upper uint64) (uint64, error) {
	graphSectionBytes, ok := encodedGraphSectionSize(
		nodes,
		level0,
		placements,
		upper,
	)
	if !ok {
		return 0, ErrGraphLimitExceeded
	}
	fileSize, ok := format.CheckedAddUint64(graphHeaderSize+graphFooterSize, graphSectionBytes)
	if !ok {
		return 0, ErrGraphLimitExceeded
	}
	return fileSize, nil
}

func encodedGraphSectionSize(nodes, level0, placements, upper uint64) (uint64, bool) {
	words, ok := format.CheckedAddUint64(nodes+1, level0)
	if !ok {
		return 0, false
	}
	for _, n := range []uint64{nodes + 1, placements + 1, upper} {
		words, ok = format.CheckedAddUint64(words, n)
		if !ok {
			return 0, false
		}
	}
	bytes, ok := format.CheckedMultiplyUint64(words, 4)
	if !ok {
		return 0, false
	}
	return format.CheckedAddUint64(bytes, aligned4(nodes))
}

func aligned4(v uint64) uint64 { return (v + 3) &^ 3 }

func zero(data []byte) bool {
	for _, value := range data {
		if value != 0 {
			return false
		}
	}
	return true
}

func putBuildInfo(dst []byte, info graphBuildInfo) {
	binary.LittleEndian.PutUint32(dst[0:4], info.BuildVersion)
	binary.LittleEndian.PutUint32(dst[4:8], info.LevelGeneratorVersion)
	binary.LittleEndian.PutUint32(dst[8:12], info.MaxNeighbors)
	binary.LittleEndian.PutUint32(dst[12:16], info.LevelZeroMaxNeighbors)
	binary.LittleEndian.PutUint32(dst[16:20], info.EfConstruction)
	binary.LittleEndian.PutUint64(dst[20:28], info.Seed)
}

func getBuildInfo(src []byte) graphBuildInfo {
	return graphBuildInfo{
		BuildVersion:          binary.LittleEndian.Uint32(src[0:4]),
		LevelGeneratorVersion: binary.LittleEndian.Uint32(src[4:8]),
		MaxNeighbors:          binary.LittleEndian.Uint32(src[8:12]),
		LevelZeroMaxNeighbors: binary.LittleEndian.Uint32(src[12:16]),
		EfConstruction:        binary.LittleEndian.Uint32(src[16:20]),
		Seed:                  binary.LittleEndian.Uint64(src[20:28]),
	}
}

func writeUint8s(writer io.Writer, values uint8Values, buffer []byte) error {
	for offset := 0; offset < values.Len(); {
		n := values.CopyTo(buffer, offset)
		if err := format.WriteAll(writer, buffer[:n]); err != nil {
			return err
		}
		offset += n
	}
	return nil
}

func writeUint32s(writer io.Writer, values uint32Values, buffer []byte, wordBuffer []uint32) error {
	for offset := 0; offset < values.Len(); {
		n := values.CopyTo(wordBuffer, offset)
		for i := 0; i < n; i++ {
			binary.LittleEndian.PutUint32(buffer[i*4:], wordBuffer[i])
		}
		if err := format.WriteAll(writer, buffer[:n*4]); err != nil {
			return err
		}
		offset += n
	}
	return nil
}

func readUint32s(data []byte, offset int, values []uint32) (int, error) {
	end := offset + len(values)*4
	if offset < 0 || end < offset || end > len(data) {
		return 0, ErrCorruptGraph
	}
	for i := range values {
		values[i] = binary.LittleEndian.Uint32(data[offset+i*4:])
	}
	return end, nil
}

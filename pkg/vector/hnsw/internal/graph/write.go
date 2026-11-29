package graph

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/format"
	"github.com/dariasmyr/fts-engine/v2/internal/hnswgraph"
)

// Write serializes an immutable graph using its read-only CSR views.
func Write(writer io.Writer, graph *hnswgraph.Graph, vectors format.FileRef) (Metadata, error) {
	if writer == nil || graph == nil || !vectors.Valid() {
		return Metadata{}, ErrCorrupt
	}
	spec := graph.Spec()
	build := graph.BuildInfo()
	entry, hasEntry := graph.Entry()
	levels := graph.Levels()
	level0Offsets := graph.Level0Offsets()
	level0Neighbors := graph.Level0Neighbors()
	upperNodeOffsets := graph.UpperNodeOffsets()
	upperLinkOffsets := graph.UpperLinkOffsets()
	upperNeighbors := graph.UpperNeighbors()
	if spec.Dimensions() <= 0 || uint64(levels.Len()) >= math.MaxUint32 ||
		uint64(level0Neighbors.Len()) >= math.MaxUint32 ||
		uint64(upperLinkOffsets.Len()-1) >= math.MaxUint32 || uint64(upperNeighbors.Len()) >= math.MaxUint32 {
		return Metadata{}, ErrCorrupt
	}
	fileSize, err := FileSize(
		uint64(levels.Len()),
		uint64(level0Neighbors.Len()),
		uint64(upperLinkOffsets.Len()-1),
		uint64(upperNeighbors.Len()),
	)
	if err != nil {
		return Metadata{}, err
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
	putBuildInfo(header[24:52], BuildInfo{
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
	header[108] = graph.MaxLevel()
	binary.LittleEndian.PutUint64(header[112:120], graphSectionBytes)
	binary.LittleEndian.PutUint64(header[120:128], fileSize)

	crc, identity := crc32.NewIEEE(), sha256.New()
	body := io.MultiWriter(writer, crc, identity)
	if err := format.WriteAll(body, header); err != nil {
		return Metadata{}, fmt.Errorf("vector/hnsw: write graph header: %w", err)
	}
	buffer := make([]byte, 64<<10)
	var wordBuffer [1024]uint32
	if err := writeUint8s(body, levels, buffer); err != nil {
		return Metadata{}, fmt.Errorf("vector/hnsw: write node levels: %w", err)
	}
	if padding := int(aligned4(uint64(levels.Len()))) - levels.Len(); padding != 0 {
		if err := format.WriteAll(body, make([]byte, padding)); err != nil {
			return Metadata{}, fmt.Errorf("vector/hnsw: write level padding: %w", err)
		}
	}

	for _, section := range [...]hnswgraph.Uint32View{
		level0Offsets,
		level0Neighbors,
		upperNodeOffsets,
		upperLinkOffsets,
		upperNeighbors,
	} {
		if err := writeUint32s(body, section, buffer, wordBuffer[:]); err != nil {
			return Metadata{}, fmt.Errorf("vector/hnsw: write graph data: %w", err)
		}
	}

	checksum := crc.Sum32()
	var footer [graphFooterSize]byte
	binary.LittleEndian.PutUint32(footer[:], checksum)
	if err := format.WriteAll(io.MultiWriter(writer, identity), footer[:]); err != nil {
		return Metadata{}, fmt.Errorf("vector/hnsw: write graph checksum: %w", err)
	}
	var digest [sha256.Size]byte
	copy(digest[:], identity.Sum(nil))
	return Metadata{FileRef: format.FileRef{Size: fileSize, SHA256: digest}, CRC32: checksum}, nil
}

func writeUint8s(writer io.Writer, values hnswgraph.Uint8View, buffer []byte) error {
	for offset := 0; offset < values.Len(); {
		n := values.CopyTo(buffer, offset)
		if err := format.WriteAll(writer, buffer[:n]); err != nil {
			return err
		}
		offset += n
	}
	return nil
}

func writeUint32s(writer io.Writer, values hnswgraph.Uint32View, buffer []byte, wordBuffer []uint32) error {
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
